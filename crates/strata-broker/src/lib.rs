use std::collections::BTreeMap;
use std::io;

use prost::Message;
use strata_core::Disk;
use strata_kv::Kv;
use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_proto::v1::command::Op;
use strata_proto::v1::{
    Command, CreateTopic, Fetch, MachineSnapshot, PartitionState, Produce, Reply, TopicRecord,
    TopicState,
};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, Default)]
pub struct BrokerConfig {
    pub log: LogConfig,
}

struct Partition<D: Disk> {
    log: Log<D>,
    next: u64,
}

struct Topic<D: Disk> {
    compact: bool,
    partitions: Vec<Partition<D>>,
}

pub struct Machine<D: Disk> {
    disk: D,
    config: BrokerConfig,
    kv: Kv,
    topics: BTreeMap<String, Topic<D>>,
}

fn reject(error: &str) -> Reply {
    Reply {
        error: error.to_string(),
        ..Reply::default()
    }
}

impl<D: Disk> Partition<D> {
    fn records(&self, from: u64, max: usize) -> io::Result<Vec<TopicRecord>> {
        self.log
            .read(from, max)?
            .into_iter()
            .map(|(offset, payload)| {
                Ok(TopicRecord {
                    offset,
                    ..TopicRecord::decode(payload.as_slice())?
                })
            })
            .collect()
    }
}

impl<D: Disk> Machine<D> {
    pub fn new(disk: D, config: BrokerConfig) -> Self {
        Self {
            disk,
            config,
            kv: Kv::default(),
            topics: BTreeMap::new(),
        }
    }

    pub fn kv(&self) -> &Kv {
        &self.kv
    }

    pub fn apply(&mut self, index: u64, data: &[u8]) -> io::Result<Reply> {
        let command = Command::decode(data)?;
        match command.op {
            None => Ok(Reply::default()),
            Some(Op::Put(_)) => {
                self.kv.apply(data)?;
                Ok(Reply::default())
            }
            Some(Op::CreateTopic(create)) => self.create_topic(create),
            Some(Op::Produce(produce)) => self.produce(index, command.now_ms, produce),
        }
    }

    fn open_partition(&self, topic: &str, partition: usize) -> io::Result<Log<D>> {
        let config = LogConfig {
            fsync: FsyncPolicy::Never,
            ..self.config.log
        };
        Log::open(self.disk.scoped(&format!("{topic}-{partition}"))?, config)
    }

    fn create_topic(&mut self, create: CreateTopic) -> io::Result<Reply> {
        let valid = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
        if create.name.is_empty() || !create.name.bytes().all(valid) {
            return Ok(reject("topic names use letters, digits, - and _"));
        }
        if !(1..=1024).contains(&create.partitions) {
            return Ok(reject("a topic has 1 to 1024 partitions"));
        }
        if self.topics.contains_key(&create.name) {
            return Ok(reject("topic exists"));
        }
        let partitions = (0..create.partitions as usize)
            .map(|p| {
                let log = self.open_partition(&create.name, p)?;
                Ok(Partition { log, next: 0 })
            })
            .collect::<io::Result<_>>()?;
        let topic = Topic {
            compact: create.compact,
            partitions,
        };
        self.topics.insert(create.name, topic);
        Ok(Reply::default())
    }

    fn produce(&mut self, index: u64, now: u64, produce: Produce) -> io::Result<Reply> {
        let Some(topic) = self.topics.get_mut(&produce.topic) else {
            return Ok(reject("unknown topic"));
        };
        let count = topic.partitions.len() as u32;
        let p = produce
            .partition
            .unwrap_or_else(|| crc32c::crc32c(&produce.key) % count);
        let Some(partition) = topic.partitions.get_mut(p as usize) else {
            return Ok(reject("unknown partition"));
        };
        let base = partition.next;
        for value in produce.values {
            let record = TopicRecord {
                offset: 0,
                raft_index: index,
                time_ms: now,
                key: produce.key.clone(),
                value,
            };
            // Offsets already on disk were written by this entry before a crash.
            if partition.next >= partition.log.next_offset() {
                partition
                    .log
                    .append_at(partition.next, &record.encode_to_vec())?;
            }
            partition.next += 1;
        }
        Ok(Reply {
            partition: p,
            offset: base,
            ..Reply::default()
        })
    }

    fn partition(&self, topic: &str, partition: u32) -> Option<&Partition<D>> {
        self.topics.get(topic)?.partitions.get(partition as usize)
    }

    pub fn fetch(&self, fetch: &Fetch) -> io::Result<Reply> {
        let Some(partition) = self.partition(&fetch.topic, fetch.partition) else {
            return Ok(reject("unknown topic or partition"));
        };
        Ok(Reply {
            records: partition.records(fetch.offset, fetch.max as usize)?,
            ..Reply::default()
        })
    }

    fn encode(&self) -> MachineSnapshot {
        MachineSnapshot {
            kv: self.kv.snapshot(),
            topics: self
                .topics
                .iter()
                .map(|(name, topic)| TopicState {
                    name: name.clone(),
                    compact: topic.compact,
                    partitions: topic
                        .partitions
                        .iter()
                        .map(|p| PartitionState {
                            next_offset: p.next,
                            records: Vec::new(),
                        })
                        .collect(),
                })
                .collect(),
        }
    }

    pub fn state(&self) -> Vec<u8> {
        self.encode().encode_to_vec()
    }

    pub fn snapshot(&mut self) -> io::Result<Vec<u8>> {
        if self.config.log.fsync == FsyncPolicy::Always {
            for topic in self.topics.values_mut() {
                for partition in &mut topic.partitions {
                    partition.log.sync()?;
                }
            }
        }
        Ok(self.state())
    }

    pub fn ship(&self, snapshot: &[u8]) -> io::Result<Vec<u8>> {
        let mut snapshot = MachineSnapshot::decode(snapshot)?;
        for topic in &mut snapshot.topics {
            let local = &self.topics[&topic.name].partitions;
            for (partition, state) in local.iter().zip(&mut topic.partitions) {
                state.records = partition.records(0, usize::MAX)?;
                state.records.retain(|r| r.offset < state.next_offset);
            }
        }
        Ok(snapshot.encode_to_vec())
    }

    pub fn restore(&mut self, data: &[u8]) -> io::Result<()> {
        let snapshot = MachineSnapshot::decode(data)?;
        self.kv = Kv::restore(&snapshot.kv)?;
        self.topics.clear();
        for topic in snapshot.topics {
            let mut partitions = Vec::new();
            for (p, state) in topic.partitions.into_iter().enumerate() {
                let mut log = self.open_partition(&topic.name, p)?;
                for record in state.records {
                    if record.offset >= log.next_offset() {
                        let stored = TopicRecord {
                            offset: 0,
                            ..record
                        };
                        log.append_at(record.offset, &stored.encode_to_vec())?;
                    }
                }
                partitions.push(Partition {
                    log,
                    next: state.next_offset,
                });
            }
            let restored = Topic {
                compact: topic.compact,
                partitions,
            };
            self.topics.insert(topic.name, restored);
        }
        Ok(())
    }
}
