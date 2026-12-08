use std::collections::BTreeMap;
use std::io;

use strata_core::Disk;

#[derive(Debug, Clone, Default)]
pub struct SimDisk {
    files: BTreeMap<String, Vec<u8>>,
}

impl SimDisk {
    fn file_mut(&mut self, name: &str) -> io::Result<&mut Vec<u8>> {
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
            .extend_from_slice(bytes);
        Ok(())
    }

    fn read_all(&self, name: &str) -> io::Result<Vec<u8>> {
        self.files.get(name).cloned().ok_or_else(|| not_found(name))
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        self.file_mut(name).map(|_| ())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(io::Error::other)?;
        self.file_mut(name)?.resize(len, 0);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files.keys().cloned().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_read_truncate_round_trip() {
        let mut disk = SimDisk::default();
        disk.append("b.log", b"hello").unwrap();
        disk.append("b.log", b" world").unwrap();
        disk.append("a.log", b"x").unwrap();
        disk.sync("b.log").unwrap();
        assert_eq!(disk.read_all("b.log").unwrap(), b"hello world");
        disk.truncate("b.log", 5).unwrap();
        assert_eq!(disk.read_all("b.log").unwrap(), b"hello");
        assert_eq!(disk.list().unwrap(), vec!["a.log", "b.log"]);
    }

    #[test]
    fn missing_file_is_not_found() {
        let mut disk = SimDisk::default();
        assert_eq!(
            disk.read_all("nope").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            disk.truncate("nope", 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
