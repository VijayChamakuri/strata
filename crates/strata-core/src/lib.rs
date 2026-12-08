#![forbid(unsafe_code)]

use std::io;

mod rng;

pub use rng::SplitMix64;

pub type NodeId = u64;

pub trait Clock {
    fn now_ms(&self) -> u64;
}

pub trait Disk {
    fn append(&mut self, name: &str, bytes: &[u8]) -> io::Result<()>;
    fn read_at(&self, name: &str, offset: u64, len: usize) -> io::Result<Vec<u8>>;
    fn len(&self, name: &str) -> io::Result<u64>;
    fn sync(&mut self, name: &str) -> io::Result<()>;
    fn truncate(&mut self, name: &str, len: u64) -> io::Result<()>;
    fn remove(&mut self, name: &str) -> io::Result<()>;
    fn rename(&mut self, from: &str, to: &str) -> io::Result<()>;
    fn list(&self) -> io::Result<Vec<String>>;
    fn scoped(&self, name: &str) -> io::Result<Self>
    where
        Self: Sized;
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
