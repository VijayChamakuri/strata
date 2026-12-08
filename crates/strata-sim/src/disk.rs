use std::collections::BTreeMap;
use std::io;

use strata_core::Disk;

#[derive(Debug, Clone, Default)]
struct SimFile {
    data: Vec<u8>,
    synced_len: usize,
    created_synced: bool,
}

#[derive(Debug, Clone, Default)]
pub struct SimDisk {
    files: BTreeMap<String, SimFile>,
}

impl SimDisk {
    pub fn crash(&mut self) {
        self.files.retain(|_, file| file.created_synced);
        for file in self.files.values_mut() {
            file.data.truncate(file.synced_len);
        }
    }

    fn file(&self, name: &str) -> io::Result<&SimFile> {
        self.files.get(name).ok_or_else(|| not_found(name))
    }

    fn file_mut(&mut self, name: &str) -> io::Result<&mut SimFile> {
        self.files.get_mut(name).ok_or_else(|| not_found(name))
    }
}

fn not_found(name: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, name.to_string())
}

impl Disk for SimDisk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.files
            .entry(name.to_string())
            .or_default()
            .data
            .extend_from_slice(bytes);
        Ok(())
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
        let file = self.file_mut(name)?;
        file.synced_len = file.data.len();
        file.created_synced = true;
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let file = self.file_mut(name)?;
        file.data.resize(len, 0);
        file.synced_len = file.synced_len.min(len);
        Ok(())
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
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
}
