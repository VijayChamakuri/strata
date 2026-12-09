#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::str::FromStr;

use strata_core::Disk;

const HEADER_BYTES: u64 = 16;
const SEGMENT_SUFFIX: &str = ".log";
const COMPACT_SUFFIX: &str = ".compact";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum FsyncPolicy {
    #[default]
    Always,
    Never,
}

impl FromStr for FsyncPolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "always" => Ok(Self::Always),
            "never" => Ok(Self::Never),
            other => Err(format!(
                "fsync policy must be always or never, got {other:?}"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LogConfig {
    pub segment_bytes: u64,
    pub fsync: FsyncPolicy,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            segment_bytes: 64 * 1024 * 1024,
            fsync: FsyncPolicy::Always,
        }
    }
}

#[derive(Debug)]
struct Segment {
    base: u64,
    name: String,
    size: u64,
    dirty: bool,
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    offset: u64,
    segment: usize,
    position: u64,
    len: u32,
}

#[derive(Debug)]
pub struct Log<D: Disk> {
    disk: D,
    config: LogConfig,
    segments: Vec<Segment>,
    base: u64,
    next: u64,
    index: Vec<Entry>,
    failed: bool,
}

pub fn segment_name(base: u64) -> String {
    format!("{base:020}{SEGMENT_SUFFIX}")
}

fn corrupt(name: &str, position: u64, reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{name}: {reason} at byte {position}"),
    )
}

enum Frame {
    Valid { len: u32, offset: u64 },
    Bad { torn_tail: bool },
}

fn frame_crc(len: u32, offset: u64, payload: &[u8]) -> u32 {
    let crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), &offset.to_le_bytes());
    crc32c::crc32c_append(crc, payload)
}

fn parse_frame(data: &[u8], position: usize) -> Frame {
    let rest = &data[position..];
    let Some(header) = rest.get(..HEADER_BYTES as usize) else {
        return Frame::Bad { torn_tail: true };
    };
    let len = u32::from_le_bytes(header[..4].try_into().unwrap());
    let crc = u32::from_le_bytes(header[4..8].try_into().unwrap());
    let offset = u64::from_le_bytes(header[8..].try_into().unwrap());
    let end = HEADER_BYTES as usize + len as usize;
    match rest.get(HEADER_BYTES as usize..end) {
        None => Frame::Bad { torn_tail: true },
        Some(payload) if frame_crc(len, offset, payload) == crc => Frame::Valid { len, offset },
        Some(_) => Frame::Bad {
            torn_tail: rest[end..].iter().all(|&byte| byte == 0),
        },
    }
}

pub fn visit_frames(
    mut data: &[u8],
    mut visit: impl FnMut(u64, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    while !data.is_empty() {
        let Frame::Valid { len, offset } = parse_frame(data, 0) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid snapshot segment",
            ));
        };
        let end = HEADER_BYTES as usize + len as usize;
        visit(offset, &data[HEADER_BYTES as usize..end])?;
        data = &data[end..];
    }
    Ok(())
}

impl<D: Disk> Log<D> {
    pub fn open(mut disk: D, config: LogConfig) -> io::Result<Self> {
        for stray in disk.list()?.iter().filter(|n| n.ends_with(COMPACT_SUFFIX)) {
            disk.remove(stray)?;
        }
        let mut names: Vec<String> = disk
            .list()?
            .into_iter()
            .filter(|name| name.ends_with(SEGMENT_SUFFIX))
            .collect();
        names.sort();
        let mut segments = Vec::new();
        let mut index: Vec<Entry> = Vec::new();
        for (i, name) in names.iter().enumerate() {
            let base = name
                .strip_suffix(SEGMENT_SUFFIX)
                .and_then(|stem| stem.parse::<u64>().ok())
                .filter(|base| segment_name(*base) == *name)
                .ok_or_else(|| corrupt(name, 0, "unexpected segment name"))?;
            let size = disk.len(name)?;
            let data = disk.read_at(name, 0, usize::try_from(size).map_err(io::Error::other)?)?;
            let is_last = i + 1 == names.len();
            let mut position = 0;
            while position < data.len() {
                match parse_frame(&data, position) {
                    Frame::Valid { len, offset } => {
                        let ordered = index.last().is_none_or(|e| offset > e.offset);
                        if offset < base || offset == u64::MAX || !ordered {
                            return Err(corrupt(
                                name,
                                position as u64,
                                "offset out of range or order",
                            ));
                        }
                        index.push(Entry {
                            offset,
                            segment: i,
                            position: position as u64,
                            len,
                        });
                        position += HEADER_BYTES as usize + len as usize;
                    }
                    Frame::Bad { torn_tail: true } if is_last => {
                        disk.truncate(name, position as u64)?;
                        disk.sync(name)?;
                        break;
                    }
                    Frame::Bad { .. } => {
                        return Err(corrupt(name, position as u64, "corrupt record"));
                    }
                }
            }
            // A reopened file may still hold bytes the previous handle never synced.
            segments.push(Segment {
                base,
                name: name.clone(),
                size: position as u64,
                dirty: true,
            });
        }
        let base = segments.first().map_or(0, |s| s.base);
        let next = segments
            .last()
            .map_or(0, |s| s.base)
            .max(index.last().map_or(0, |e| e.offset + 1));
        Ok(Self {
            disk,
            config,
            segments,
            base,
            next,
            index,
            failed: false,
        })
    }

    pub fn append(&mut self, payload: &[u8]) -> io::Result<u64> {
        let offset = self.next;
        self.append_at(offset, payload)?;
        Ok(offset)
    }

    pub fn append_at(&mut self, offset: u64, payload: &[u8]) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other(
                "log failed on an earlier write; reopen to recover",
            ));
        }
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "record too large"))?;
        let frame_bytes = HEADER_BYTES + u64::from(len);
        let roll = self.segments.last().is_none_or(|active| {
            active.size > 0 && active.size + frame_bytes > self.config.segment_bytes
        });
        if roll {
            self.segments.push(Segment {
                base: offset,
                name: segment_name(offset),
                size: 0,
                dirty: false,
            });
        }
        let mut frame = Vec::with_capacity(frame_bytes as usize);
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&frame_crc(len, offset, payload).to_le_bytes());
        frame.extend_from_slice(&offset.to_le_bytes());
        frame.extend_from_slice(payload);
        let segment = self.segments.len() - 1;
        let active = &mut self.segments[segment];
        // After a failed write or fsync the on-disk tail is unknown; only reopen may repair it.
        self.failed = true;
        self.disk.append(&active.name, &frame)?;
        self.failed = false;
        active.dirty = true;
        self.index.push(Entry {
            offset,
            segment,
            position: active.size,
            len,
        });
        active.size += frame_bytes;
        self.next = offset + 1;
        if self.config.fsync == FsyncPolicy::Always {
            self.sync()?;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.failed = true;
        for segment in self.segments.iter_mut().filter(|s| s.dirty) {
            self.disk.sync(&segment.name)?;
            segment.dirty = false;
        }
        self.failed = false;
        Ok(())
    }

    pub fn compact(
        &mut self,
        mut classify: impl FnMut(&[u8]) -> (Vec<u8>, bool),
    ) -> io::Result<()> {
        let mut newest = BTreeMap::new();
        let mut removable = BTreeSet::new();
        for (offset, payload) in self.read(0, usize::MAX)? {
            let (key, expired) = classify(&payload);
            newest.insert(key, offset);
            if expired {
                removable.insert(offset);
            }
        }
        let keep: BTreeSet<u64> = newest
            .into_values()
            .filter(|offset| !removable.contains(offset))
            .collect();
        for segment in 0..self.segments.len().saturating_sub(1) {
            let start = self.index.partition_point(|e| e.segment < segment);
            let end = self.index.partition_point(|e| e.segment <= segment);
            if self.index[start..end]
                .iter()
                .all(|e| keep.contains(&e.offset))
            {
                continue;
            }
            let name = self.segments[segment].name.clone();
            let mut data = Vec::new();
            let mut kept = Vec::new();
            for entry in self.index[start..end]
                .iter()
                .filter(|e| keep.contains(&e.offset))
            {
                let frame_bytes = HEADER_BYTES as usize + entry.len as usize;
                let frame = self.disk.read_at(&name, entry.position, frame_bytes)?;
                kept.push(Entry {
                    position: data.len() as u64,
                    ..*entry
                });
                data.extend_from_slice(&frame);
            }
            let temp = format!("{name}{COMPACT_SUFFIX}");
            self.failed = true;
            self.disk.append(&temp, &data)?;
            self.disk.sync(&temp)?;
            self.disk.rename(&temp, &name)?;
            self.failed = false;
            self.segments[segment].size = data.len() as u64;
            self.segments[segment].dirty = false;
            self.index.splice(start..end, kept);
        }
        Ok(())
    }

    pub fn truncate_after(&mut self, offset: u64) -> io::Result<()> {
        let first = self.position(offset);
        let Some(&entry) = self.index.get(first) else {
            return Ok(());
        };
        self.failed = true;
        while self.segments.len() > entry.segment + 1 {
            let segment = self.segments.pop().unwrap();
            self.disk.remove(&segment.name)?;
        }
        let active = &mut self.segments[entry.segment];
        self.disk.truncate(&active.name, entry.position)?;
        self.disk.sync(&active.name)?;
        active.size = entry.position;
        self.index.truncate(first);
        self.next = offset;
        self.failed = false;
        Ok(())
    }

    pub fn truncate_before(&mut self, offset: u64) -> io::Result<()> {
        let next = self.next;
        let whole = (0..self.segments.len())
            .take_while(|&i| self.segments.get(i + 1).map_or(next, |s| s.base) <= offset)
            .count();
        self.failed = true;
        for segment in self.segments.drain(..whole) {
            self.disk.remove(&segment.name)?;
        }
        self.base = self.segments.first().map_or(next, |segment| segment.base);
        let removed = self.index.partition_point(|e| e.segment < whole);
        self.index.drain(..removed);
        for entry in &mut self.index {
            entry.segment -= whole;
        }
        self.failed = false;
        Ok(())
    }

    pub fn reset(&mut self, base: u64) -> io::Result<()> {
        self.failed = true;
        while let Some(segment) = self.segments.pop() {
            self.disk.remove(&segment.name)?;
        }
        self.index.clear();
        self.base = base;
        self.next = base;
        self.failed = false;
        Ok(())
    }

    pub fn first_offset(&self) -> u64 {
        self.base
    }

    pub fn next_offset(&self) -> u64 {
        self.next
    }

    pub fn bytes(&self) -> u64 {
        self.segments.iter().map(|s| s.size).sum()
    }

    pub fn pin_segments<T>(
        &self,
        mut pin: impl FnMut(&D, &str, u64) -> io::Result<T>,
    ) -> io::Result<Vec<T>> {
        self.segments
            .iter()
            .map(|s| pin(&self.disk, &s.name, s.size))
            .collect()
    }

    fn position(&self, offset: u64) -> usize {
        self.index.partition_point(|e| e.offset < offset)
    }

    pub fn read(&self, from: u64, max: usize) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let start = self.position(from);
        let end = start.saturating_add(max).min(self.index.len());
        self.index[start..end]
            .iter()
            .map(|entry| {
                let name = &self.segments[entry.segment].name;
                let payload =
                    self.disk
                        .read_at(name, entry.position + HEADER_BYTES, entry.len as usize)?;
                Ok((entry.offset, payload))
            })
            .collect()
    }

    pub fn disk_mut(&mut self) -> &mut D {
        &mut self.disk
    }

    pub fn into_disk(self) -> D {
        self.disk
    }
}
