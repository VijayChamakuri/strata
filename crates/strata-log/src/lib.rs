use std::io;
use std::str::FromStr;

use strata_core::Disk;

const HEADER_BYTES: u64 = 8;
const SEGMENT_SUFFIX: &str = ".log";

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
}

#[derive(Debug, Clone, Copy)]
struct Entry {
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
    Valid(u32),
    Bad { torn_tail: bool },
}

fn frame_crc(len: u32, payload: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), payload)
}

fn parse_frame(data: &[u8], position: usize) -> Frame {
    let rest = &data[position..];
    let Some(header) = rest.get(..HEADER_BYTES as usize) else {
        return Frame::Bad { torn_tail: true };
    };
    let len = u32::from_le_bytes(header[..4].try_into().unwrap());
    let crc = u32::from_le_bytes(header[4..].try_into().unwrap());
    let end = HEADER_BYTES as usize + len as usize;
    match rest.get(HEADER_BYTES as usize..end) {
        None => Frame::Bad { torn_tail: true },
        Some(payload) if frame_crc(len, payload) == crc => Frame::Valid(len),
        Some(_) => Frame::Bad {
            torn_tail: end == rest.len() || rest.iter().all(|&byte| byte == 0),
        },
    }
}

impl<D: Disk> Log<D> {
    pub fn open(mut disk: D, config: LogConfig) -> io::Result<Self> {
        let mut names: Vec<String> = disk
            .list()?
            .into_iter()
            .filter(|name| name.ends_with(SEGMENT_SUFFIX))
            .collect();
        names.sort();
        let mut segments = Vec::new();
        let mut start = None;
        let mut index = Vec::new();
        for (i, name) in names.iter().enumerate() {
            let base = name
                .strip_suffix(SEGMENT_SUFFIX)
                .and_then(|stem| stem.parse::<u64>().ok())
                .filter(|base| segment_name(*base) == *name)
                .ok_or_else(|| corrupt(name, 0, "unexpected segment name"))?;
            if base != *start.get_or_insert(base) + index.len() as u64 {
                return Err(corrupt(
                    name,
                    0,
                    "segment base does not follow previous segment",
                ));
            }
            let size = disk.len(name)?;
            let data = disk.read_at(name, 0, usize::try_from(size).map_err(io::Error::other)?)?;
            let is_last = i + 1 == names.len();
            let mut position = 0;
            while position < data.len() {
                match parse_frame(&data, position) {
                    Frame::Valid(len) => {
                        index.push(Entry {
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
            segments.push(Segment {
                base,
                name: name.clone(),
                size: position as u64,
            });
        }
        Ok(Self {
            disk,
            config,
            segments,
            base: start.unwrap_or(0),
            index,
            failed: false,
        })
    }

    pub fn append(&mut self, payload: &[u8]) -> io::Result<u64> {
        if self.failed {
            return Err(io::Error::other(
                "log failed on an earlier write; reopen to recover",
            ));
        }
        let len = u32::try_from(payload.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "record too large"))?;
        let frame_bytes = HEADER_BYTES + u64::from(len);
        let offset = self.next_offset();
        let roll = self.segments.last().is_none_or(|active| {
            active.size > 0 && active.size + frame_bytes > self.config.segment_bytes
        });
        if roll {
            self.segments.push(Segment {
                base: offset,
                name: segment_name(offset),
                size: 0,
            });
        }
        let mut frame = Vec::with_capacity(frame_bytes as usize);
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&frame_crc(len, payload).to_le_bytes());
        frame.extend_from_slice(payload);
        let segment = self.segments.len() - 1;
        let active = &mut self.segments[segment];
        // After a failed write or fsync the on-disk tail is unknown; only reopen may repair it.
        self.failed = true;
        self.disk.append(&active.name, &frame)?;
        if self.config.fsync == FsyncPolicy::Always {
            self.disk.sync(&active.name)?;
        }
        self.failed = false;
        self.index.push(Entry {
            segment,
            position: active.size,
            len,
        });
        active.size += frame_bytes;
        Ok(offset)
    }

    pub fn truncate_after(&mut self, offset: u64) -> io::Result<()> {
        let Some(&entry) = offset
            .checked_sub(self.base)
            .and_then(|i| self.index.get(usize::try_from(i).ok()?))
        else {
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
        self.index.truncate((offset - self.base) as usize);
        self.failed = false;
        Ok(())
    }

    pub fn truncate_before(&mut self, offset: u64) -> io::Result<()> {
        let next = self.next_offset();
        let whole = (0..self.segments.len())
            .take_while(|&i| self.segments.get(i + 1).map_or(next, |s| s.base) <= offset)
            .count();
        self.failed = true;
        for segment in self.segments.drain(..whole) {
            self.disk.remove(&segment.name)?;
        }
        let base = self.segments.first().map_or(next, |segment| segment.base);
        self.index.drain(..(base - self.base) as usize);
        for entry in &mut self.index {
            entry.segment -= whole;
        }
        self.base = base;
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
        self.failed = false;
        Ok(())
    }

    pub fn first_offset(&self) -> u64 {
        self.base
    }

    pub fn next_offset(&self) -> u64 {
        self.base + self.index.len() as u64
    }

    pub fn read(&self, from: u64, max: usize) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let start = usize::try_from(from.saturating_sub(self.base))
            .unwrap_or(usize::MAX)
            .min(self.index.len());
        let end = start.saturating_add(max).min(self.index.len());
        (start..end)
            .map(|i| {
                let entry = self.index[i];
                let name = &self.segments[entry.segment].name;
                let payload =
                    self.disk
                        .read_at(name, entry.position + HEADER_BYTES, entry.len as usize)?;
                Ok((self.base + i as u64, payload))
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
