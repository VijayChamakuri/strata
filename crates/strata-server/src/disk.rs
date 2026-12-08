use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use strata_core::Disk;

#[derive(Debug, Clone)]
pub struct FsDisk {
    dir: PathBuf,
}

impl FsDisk {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir: dir.as_ref().to_path_buf(),
        })
    }
}

impl Disk for FsDisk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()> {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join(name))?
            .write_all(bytes)
    }

    fn read_all(&self, name: &str) -> io::Result<Vec<u8>> {
        fs::read(self.dir.join(name))
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        File::open(self.dir.join(name))?.sync_all()
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        OpenOptions::new()
            .write(true)
            .open(self.dir.join(name))?
            .set_len(len)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        names.sort();
        Ok(names)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_read_truncate_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut disk = FsDisk::open(dir.path()).unwrap();
        disk.append("b.log", b"hello").unwrap();
        disk.append("b.log", b" world").unwrap();
        disk.append("a.log", b"x").unwrap();
        disk.sync("b.log").unwrap();
        assert_eq!(disk.read_all("b.log").unwrap(), b"hello world");
        disk.truncate("b.log", 5).unwrap();
        assert_eq!(disk.read_all("b.log").unwrap(), b"hello");
        assert_eq!(disk.list().unwrap(), vec!["a.log", "b.log"]);
        assert_eq!(
            disk.read_all("nope").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}
