use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;

use strata_core::{Disk, SplitMix64};

#[derive(Debug, Default)]
struct SimFile {
    data: Vec<u8>,
    synced_len: usize,
    created_synced: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DiskFaults {
    pub torn_writes: bool,
    pub fsync_lie_per_mille: u64,
}

#[derive(Debug)]
struct State {
    files: BTreeMap<String, SimFile>,
    rng: SplitMix64,
    faults: DiskFaults,
    fail_after: Option<u64>,
    syncs: u64,
}

#[derive(Debug)]
pub struct SimDisk {
    state: Rc<RefCell<State>>,
    prefix: String,
}

impl Default for SimDisk {
    fn default() -> Self {
        Self::with_faults(0, DiskFaults::default())
    }
}

impl SimDisk {
    pub fn with_faults(seed: u64, faults: DiskFaults) -> Self {
        let state = State {
            files: BTreeMap::new(),
            rng: SplitMix64::new(seed),
            faults,
            fail_after: None,
            syncs: 0,
        };
        Self {
            state: Rc::new(RefCell::new(state)),
            prefix: String::new(),
        }
    }

    pub fn set_faults(&mut self, faults: DiskFaults) {
        self.state.borrow_mut().faults = faults;
    }

    pub fn fail_after(&mut self, ops: u64) {
        self.state.borrow_mut().fail_after = Some(ops);
    }

    pub fn syncs(&self) -> u64 {
        self.state.borrow().syncs
    }

    pub fn crash(&mut self) {
        let state = &mut *self.state.borrow_mut();
        state.files.retain(|_, file| file.created_synced);
        for file in state.files.values_mut() {
            let unsynced = (file.data.len() - file.synced_len) as u64;
            let (kept, zeros) = if state.faults.torn_writes {
                let kept = state.rng.below(unsynced + 1);
                let zeros = state.rng.below(2) * state.rng.below(unsynced - kept + 1);
                (kept, zeros)
            } else {
                (0, 0)
            };
            file.data.truncate(file.synced_len + kept as usize);
            file.data.resize(file.data.len() + zeros as usize, 0);
            file.synced_len = file.data.len();
        }
        state.fail_after = None;
    }

    fn path(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }
}

impl State {
    fn power_cut(&mut self) -> bool {
        match self.fail_after.as_mut() {
            Some(0) => true,
            Some(remaining) => {
                *remaining -= 1;
                false
            }
            None => false,
        }
    }

    fn file(&self, path: &str) -> io::Result<&SimFile> {
        self.files.get(path).ok_or_else(|| not_found(path))
    }

    fn file_mut(&mut self, path: &str) -> io::Result<&mut SimFile> {
        self.files.get_mut(path).ok_or_else(|| not_found(path))
    }
}

fn power_loss() -> io::Error {
    io::Error::other("simulated power loss")
}

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, name.to_string())
}

impl Disk for SimDisk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let state = &mut *self.state.borrow_mut();
        let cut = state.power_cut();
        let written = if cut {
            state.rng.below(bytes.len() as u64 + 1) as usize
        } else {
            bytes.len()
        };
        state
            .files
            .entry(self.path(name))
            .or_default()
            .data
            .extend_from_slice(&bytes[..written]);
        if cut { Err(power_loss()) } else { Ok(()) }
    }

    fn read_at(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let state = self.state.borrow();
        let data = &state.file(&self.path(name))?.data;
        usize::try_from(offset)
            .ok()
            .and_then(|start| data.get(start..start.checked_add(len)?))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        Ok(self.state.borrow().file(&self.path(name))?.data.len() as u64)
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        let state = &mut *self.state.borrow_mut();
        if state.power_cut() {
            return Err(power_loss());
        }
        state.syncs += 1;
        let lie = state.faults.fsync_lie_per_mille > 0
            && state.rng.below(1000) < state.faults.fsync_lie_per_mille;
        let file = state.file_mut(&self.path(name))?;
        if lie {
            return Ok(());
        }
        file.synced_len = file.data.len();
        file.created_synced = true;
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        let state = &mut *self.state.borrow_mut();
        if state.power_cut() {
            return Err(power_loss());
        }
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let file = state.file_mut(&self.path(name))?;
        file.data.resize(len, 0);
        file.synced_len = file.synced_len.min(len);
        Ok(())
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
        let state = &mut *self.state.borrow_mut();
        if state.power_cut() {
            return Err(power_loss());
        }
        let path = self.path(name);
        state
            .files
            .remove(&path)
            .map(|_| ())
            .ok_or_else(|| not_found(&path))
    }

    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        let state = &mut *self.state.borrow_mut();
        if state.power_cut() {
            return Err(power_loss());
        }
        let path = self.path(from);
        let file = state.files.remove(&path).ok_or_else(|| not_found(&path))?;
        state.files.insert(self.path(to), file);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self
            .state
            .borrow()
            .files
            .keys()
            .filter_map(|path| path.strip_prefix(&self.prefix))
            .filter(|name| !name.contains('/'))
            .map(str::to_string)
            .collect())
    }

    fn scoped(&self, name: &str) -> io::Result<Self> {
        Ok(Self {
            state: Rc::clone(&self.state),
            prefix: self.path(&format!("{name}/")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contents(disk: &SimDisk, name: &str) -> Vec<u8> {
        disk.read_at(name, 0, disk.len(name).unwrap() as usize)
            .unwrap()
    }

    #[test]
    fn append_read_truncate_round_trip() {
        let mut disk = SimDisk::default();
        disk.append("b.log", b"hello").unwrap();
        disk.append("b.log", b" world").unwrap();
        disk.append("a.log", b"x").unwrap();
        assert_eq!(disk.len("b.log").unwrap(), 11);
        assert_eq!(disk.read_at("b.log", 6, 5).unwrap(), b"world");
        disk.truncate("b.log", 5).unwrap();
        assert_eq!(contents(&disk, "b.log"), b"hello");
        assert_eq!(disk.list().unwrap(), vec!["a.log", "b.log"]);
    }

    #[test]
    fn read_past_end_and_missing_file_fail() {
        let mut disk = SimDisk::default();
        disk.append("a", b"abc").unwrap();
        assert_eq!(
            disk.read_at("a", 2, 2).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            disk.read_at("nope", 0, 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            disk.truncate("nope", 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn crash_keeps_only_synced_bytes_and_files() {
        let mut disk = SimDisk::default();
        disk.append("kept", b"durable").unwrap();
        disk.sync("kept").unwrap();
        disk.append("kept", b" volatile").unwrap();
        disk.append("lost", b"never synced").unwrap();
        disk.append("removed", b"gone").unwrap();
        disk.sync("removed").unwrap();
        disk.remove("removed").unwrap();
        disk.crash();
        assert_eq!(disk.list().unwrap(), vec!["kept"]);
        assert_eq!(contents(&disk, "kept"), b"durable");
    }

    #[test]
    fn truncate_below_synced_length_is_not_undone_by_crash() {
        let mut disk = SimDisk::default();
        disk.append("f", b"abcdef").unwrap();
        disk.sync("f").unwrap();
        disk.truncate("f", 2).unwrap();
        disk.append("f", b"XYZW").unwrap();
        disk.crash();
        assert_eq!(contents(&disk, "f"), b"ab");
    }

    fn torn(seed: u64) -> SimDisk {
        SimDisk::with_faults(
            seed,
            DiskFaults {
                torn_writes: true,
                fsync_lie_per_mille: 0,
            },
        )
    }

    #[test]
    fn crash_keeps_synced_bytes_plus_a_torn_prefix_or_zeros() {
        let unsynced: Vec<u8> = (1..=100).collect();
        let (mut partial, mut zero_filled) = (false, false);
        for seed in 0..50 {
            let mut disk = torn(seed);
            disk.append("f", b"durable").unwrap();
            disk.sync("f").unwrap();
            disk.append("f", &unsynced).unwrap();
            disk.crash();
            let after = contents(&disk, "f");
            assert_eq!(&after[..7], b"durable");
            let tail = &after[7..];
            let kept = tail.iter().take_while(|&&b| b != 0).count();
            assert_eq!(tail[..kept], unsynced[..kept]);
            assert!(tail[kept..].iter().all(|&b| b == 0));
            assert!(tail.len() <= unsynced.len());
            partial |= kept > 0 && kept < unsynced.len();
            zero_filled |= tail.len() > kept;
        }
        assert!(partial && zero_filled);
    }

    #[test]
    fn power_cut_tears_the_failing_write() {
        let mut disk = torn(9);
        disk.append("f", b"synced").unwrap();
        disk.sync("f").unwrap();
        disk.fail_after(1);
        disk.append("f", b"whole").unwrap();
        assert!(disk.append("f", &[7; 64]).is_err());
        assert!(disk.sync("f").is_err());
        assert!(disk.len("f").unwrap() <= 6 + 5 + 64);
        disk.crash();
        assert_eq!(disk.read_at("f", 0, 6).unwrap(), b"synced");
        disk.append("f", b"after").unwrap();
        disk.sync("f").unwrap();
    }

    #[test]
    fn fsync_lie_loses_acknowledged_bytes() {
        let mut disk = SimDisk::with_faults(
            1,
            DiskFaults {
                torn_writes: false,
                fsync_lie_per_mille: 1000,
            },
        );
        disk.append("f", b"acked").unwrap();
        disk.sync("f").unwrap();
        disk.crash();
        assert!(disk.list().unwrap().is_empty());
    }

    #[test]
    fn scoped_disks_share_files_crashes_and_power_cuts() {
        let mut root = SimDisk::default();
        let mut part = root.scoped("t-0").unwrap();
        part.append("00.log", b"record").unwrap();
        part.sync("00.log").unwrap();
        root.append("raft", b"entry").unwrap();
        root.sync("raft").unwrap();
        assert_eq!(root.list().unwrap(), vec!["raft"]);
        assert_eq!(part.list().unwrap(), vec!["00.log"]);
        root.fail_after(0);
        assert!(part.append("00.log", b"lost").is_err());
        root.crash();
        assert_eq!(contents(&part, "00.log"), b"record");
        assert_eq!(part.syncs(), 2);
    }

    #[test]
    fn rename_replaces_the_target_and_survives_a_crash() {
        let mut disk = SimDisk::default();
        disk.append("seg", b"old").unwrap();
        disk.sync("seg").unwrap();
        disk.append("seg.compact", b"new").unwrap();
        disk.sync("seg.compact").unwrap();
        disk.rename("seg.compact", "seg").unwrap();
        disk.crash();
        assert_eq!(disk.list().unwrap(), vec!["seg"]);
        assert_eq!(contents(&disk, "seg"), b"new");
        disk.fail_after(0);
        assert!(disk.rename("seg", "other").is_err());
        assert_eq!(disk.list().unwrap(), vec!["seg"]);
    }
}
