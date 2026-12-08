use std::collections::BTreeMap;
use std::io;

use strata_core::{Disk, SplitMix64};

#[derive(Debug, Clone, Default)]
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

#[derive(Debug, Clone)]
pub struct SimDisk {
    files: BTreeMap<String, SimFile>,
    rng: SplitMix64,
    faults: DiskFaults,
    fail_after: Option<u64>,
}

impl Default for SimDisk {
    fn default() -> Self {
        Self::with_faults(0, DiskFaults::default())
    }
}

impl SimDisk {
    pub fn with_faults(seed: u64, faults: DiskFaults) -> Self {
        Self {
            files: BTreeMap::new(),
            rng: SplitMix64::new(seed),
            faults,
            fail_after: None,
        }
    }

    pub fn set_faults(&mut self, faults: DiskFaults) {
        self.faults = faults;
    }

    pub fn fail_after(&mut self, ops: u64) {
        self.fail_after = Some(ops);
    }

    pub fn crash(&mut self) {
        self.files.retain(|_, file| file.created_synced);
        for file in self.files.values_mut() {
            let unsynced = (file.data.len() - file.synced_len) as u64;
            let (kept, zeros) = if self.faults.torn_writes {
                let kept = self.rng.below(unsynced + 1);
                let zeros = self.rng.below(2) * self.rng.below(unsynced - kept + 1);
                (kept, zeros)
            } else {
                (0, 0)
            };
            file.data.truncate(file.synced_len + kept as usize);
            file.data.resize(file.data.len() + zeros as usize, 0);
            file.synced_len = file.data.len();
        }
        self.fail_after = None;
    }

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

    fn file(&self, name: &str) -> io::Result<&SimFile> {
        self.files.get(name).ok_or_else(|| not_found(name))
    }

    fn file_mut(&mut self, name: &str) -> io::Result<&mut SimFile> {
        self.files.get_mut(name).ok_or_else(|| not_found(name))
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
        let cut = self.power_cut();
        let written = if cut {
            self.rng.below(bytes.len() as u64 + 1) as usize
        } else {
            bytes.len()
        };
        self.files
            .entry(name.to_string())
            .or_default()
            .data
            .extend_from_slice(&bytes[..written]);
        if cut { Err(power_loss()) } else { Ok(()) }
    }

    fn read_at(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let data = &self.file(name)?.data;
        usize::try_from(offset)
            .ok()
            .and_then(|start| data.get(start..start.checked_add(len)?))
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        Ok(self.file(name)?.data.len() as u64)
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        if self.power_cut() {
            return Err(power_loss());
        }
        let lie = self.faults.fsync_lie_per_mille > 0
            && self.rng.below(1000) < self.faults.fsync_lie_per_mille;
        let file = self.file_mut(name)?;
        if lie {
            return Ok(());
        }
        file.synced_len = file.data.len();
        file.created_synced = true;
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        if self.power_cut() {
            return Err(power_loss());
        }
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let file = self.file_mut(name)?;
        file.data.resize(len, 0);
        file.synced_len = file.synced_len.min(len);
        Ok(())
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
        if self.power_cut() {
            return Err(power_loss());
        }
        self.files
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| not_found(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files.keys().cloned().collect())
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
}
