use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use prometheus_client::metrics::histogram::Histogram;
use strata_core::Disk;

#[derive(Debug)]
pub struct FsDisk {
    dir: PathBuf,
    files: BTreeMap<String, File>,
    created: BTreeSet<String>,
    fsync_duration: Option<Histogram>,
}

impl FsDisk {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_inner(dir, None)
    }

    pub fn open_with_metrics(dir: impl AsRef<Path>, fsync_duration: Histogram) -> io::Result<Self> {
        Self::open_inner(dir, Some(fsync_duration))
    }

    fn open_inner(dir: impl AsRef<Path>, fsync_duration: Option<Histogram>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                let name = entry.file_name().to_string_lossy().into_owned();
                files.insert(name, open_rw(&entry.path(), false)?);
            }
        }
        Ok(Self {
            dir,
            files,
            created: BTreeSet::new(),
            fsync_duration,
        })
    }

    pub(crate) fn file(&self, name: &str) -> io::Result<&File> {
        self.files
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, name.to_string()))
    }
}

fn open_rw(path: &Path, create: bool) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .append(true)
        .create_new(create)
        .open(path)
}

impl Disk for FsDisk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()> {
        if !self.files.contains_key(name) {
            let file = open_rw(&self.dir.join(name), true)?;
            self.files.insert(name.to_string(), file);
            self.created.insert(name.to_string());
        }
        self.file(name)?.write_all(bytes)
    }

    fn read_at(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0; len];
        self.file(name)?.read_exact_at(&mut buf, offset)?;
        Ok(buf)
    }

    fn len(&self, name: &str) -> io::Result<u64> {
        Ok(self.file(name)?.metadata()?.len())
    }

    fn sync(&mut self, name: &str) -> io::Result<()> {
        let start = Instant::now();
        self.file(name)?.sync_all()?;
        if self.created.contains(name) {
            File::open(&self.dir)?.sync_all()?;
            self.created.remove(name);
        }
        if let Some(histogram) = &self.fsync_duration {
            histogram.observe(start.elapsed().as_secs_f64());
        }
        Ok(())
    }

    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()> {
        self.file(name)?.set_len(len)
    }

    fn remove(&mut self, name: &str) -> io::Result<()> {
        self.file(name)?;
        fs::remove_file(self.dir.join(name))?;
        self.files.remove(name);
        self.created.remove(name);
        File::open(&self.dir)?.sync_all()
    }

    fn rename(&mut self, from: &str, to: &str) -> io::Result<()> {
        self.file(from)?;
        fs::rename(self.dir.join(from), self.dir.join(to))?;
        let file = self.files.remove(from).expect("checked above");
        self.files.insert(to.to_string(), file);
        self.created.remove(from);
        File::open(&self.dir)?.sync_all()
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files.keys().cloned().collect())
    }

    fn scoped(&self, name: &str) -> io::Result<Self> {
        let dir = self.dir.join(name);
        match fs::create_dir(&dir) {
            Ok(()) => File::open(&self.dir)?.sync_all()?,
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err),
        }
        Self::open_inner(dir, self.fsync_duration.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_at_len_truncate_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let mut disk = FsDisk::open(dir.path()).unwrap();
        disk.append("b.log", b"hello").unwrap();
        disk.append("b.log", b" world").unwrap();
        disk.append("a.log", b"x").unwrap();
        disk.sync("b.log").unwrap();
        assert_eq!(disk.len("b.log").unwrap(), 11);
        assert_eq!(disk.read_at("b.log", 6, 5).unwrap(), b"world");
        disk.truncate("b.log", 5).unwrap();
        disk.append("b.log", b"!").unwrap();
        assert_eq!(disk.read_at("b.log", 0, 6).unwrap(), b"hello!");
        assert_eq!(disk.list().unwrap(), vec!["a.log", "b.log"]);
        assert_eq!(
            disk.read_at("b.log", 4, 10).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            disk.len("nope").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn synced_file_is_listed_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let mut disk = FsDisk::open(dir.path()).unwrap();
        disk.append("00.log", b"data").unwrap();
        disk.sync("00.log").unwrap();
        disk.append("01.log", b"removed").unwrap();
        disk.sync("01.log").unwrap();
        disk.remove("01.log").unwrap();
        drop(disk);
        let disk = FsDisk::open(dir.path()).unwrap();
        assert_eq!(disk.list().unwrap(), vec!["00.log"]);
        assert_eq!(disk.read_at("00.log", 0, 4).unwrap(), b"data");
    }

    #[test]
    fn scoped_dirs_and_renames_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let disk = FsDisk::open(dir.path()).unwrap();
        let mut part = disk.scoped("t-0").unwrap();
        part.append("00.log", b"old").unwrap();
        part.sync("00.log").unwrap();
        part.append("00.log.compact", b"new").unwrap();
        part.sync("00.log.compact").unwrap();
        part.rename("00.log.compact", "00.log").unwrap();
        assert_eq!(part.list().unwrap(), vec!["00.log"]);
        drop(part);
        let disk = FsDisk::open(dir.path()).unwrap();
        assert!(disk.list().unwrap().is_empty());
        let part = disk.scoped("t-0").unwrap();
        assert_eq!(part.read_at("00.log", 0, 3).unwrap(), b"new");
    }
}
