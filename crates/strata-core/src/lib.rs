use std::io;

pub type NodeId = u64;

pub trait Clock {
    fn now_ms(&self) -> u64;
}

pub trait Disk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn read_all(&self, name: &str) -> io::Result<Vec<u8>>;
    fn sync(&mut self, name: &str) -> io::Result<()>;
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()>;
    fn list(&self) -> io::Result<Vec<String>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: Vec<u8>,
}

pub trait Network {
    fn send(&mut self, to: NodeId, payload: Vec<u8>);
    fn recv(&mut self) -> Option<Envelope>;
}
