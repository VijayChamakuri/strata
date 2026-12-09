#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io;

use prost::Message;
use strata_core::Disk;
use strata_kv::Kv;
use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_proto::v1::command::Op;
use strata_proto::v1::{
    Command, CommitOffset, CreateTopic, Fetch, FetchOffset, JoinGroup, MachineSnapshot,
    PartitionState, Produce, Reply, TopicPartition, TopicRecord, TopicState,
};

use crate::groups::Group;

mod groups;
#[cfg(test)]
mod tests;

pub const INJECTED: &[&str] = &[
    #[cfg(feature = "injected-commit-stale-generation")]
    "injected-commit-stale-generation",
];

#[derive(Debug, Clone, Copy)]
pub struct BrokerConfig {
    pub log: LogConfig,
    pub tombstone_ms: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            log: LogConfig::default(),
            tombstone_ms: 24 * 60 * 60 * 1000,
        }
    }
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
    groups: BTreeMap<String, Group>,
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
            groups: BTreeMap::new(),
        }
    }

    pub fn kv(&self) -> &Kv {
        &self.kv
    }

    pub fn partition_logs(&self) -> impl Iterator<Item = (&str, usize, &Log<D>)> {
        self.topics.iter().flat_map(|(name, topic)| {
            topic
                .partitions
                .iter()
                .enumerate()
                .map(move |(i, p)| (name.as_str(), i, &p.log))
        })
    }

    pub fn apply(&mut self, index: u64, data: &[u8]) -> io::Result<Reply> {
        let command = Command::decode(data)?;
        let now = command.now_ms;
        for group in self.groups.values_mut() {
            group.expire(now);
        }
        match command.op {
            None => Ok(Reply::default()),
            Some(Op::Put(_)) => {
                self.kv.apply(data)?;
                Ok(Reply::default())
            }
            Some(Op::CreateTopic(create)) => self.create_topic(create),
            Some(Op::Produce(produce)) => self.produce(index, now, produce),
            Some(Op::JoinGroup(join)) => Ok(self.join(join, now)),
            Some(Op::Heartbeat(beat)) => {
                Ok(self.member_op(&beat.group, &beat.member, |g, id| g.heartbeat(id, now)))
            }
            Some(Op::LeaveGroup(leave)) => {
                Ok(self.member_op(&leave.group, &leave.member, Group::leave))
            }
            Some(Op::CommitOffset(commit)) => Ok(self.commit(commit)),
        }
    }

    fn group_reply(&self, group: &str, member: &str) -> Reply {
        let group = &self.groups[group];
        let partitions = |topic: &str| self.topics[topic].partitions.len() as u32;
        Reply {
            generation: group.generation,
            assignment: group.assignment(member, &partitions),
            ..Reply::default()
        }
    }

    fn join(&mut self, join: JoinGroup, now: u64) -> Reply {
        if join.topics.iter().any(|t| !self.topics.contains_key(t)) {
            return reject("unknown topic");
        }
        let group = self.groups.entry(join.group.clone()).or_default();
        group.join(
            join.member.clone(),
            join.topics,
            join.session_timeout_ms,
            now,
        );
        self.group_reply(&join.group, &join.member)
    }

    fn member_op(
        &mut self,
        group: &str,
        member: &str,
        op: impl FnOnce(&mut Group, &str) -> bool,
    ) -> Reply {
        if !self.groups.get_mut(group).is_some_and(|g| op(g, member)) {
            return reject("unknown member");
        }
        self.group_reply(group, member)
    }

    fn commit(&mut self, commit: CommitOffset) -> Reply {
        let topics = &self.topics;
        let Some(group) = self.groups.get_mut(&commit.group) else {
            return reject("unknown group");
        };
        let partitions = |topic: &str| topics[topic].partitions.len() as u32;
        let owned = TopicPartition {
            topic: commit.topic.clone(),
            partition: commit.partition,
        };
        if commit.generation != group.generation {
            if !cfg!(feature = "injected-commit-stale-generation") {
                return reject("stale generation");
            }
        } else if !group
            .assignment(&commit.member, &partitions)
            .contains(&owned)
        {
            return reject("not the partition owner");
        }
        group
            .offsets
            .insert((commit.topic, commit.partition), commit.offset);
        Reply::default()
    }

    pub fn fetch_offset(&self, fetch: &FetchOffset) -> Reply {
        let offset = self.groups.get(&fetch.group).and_then(|g| {
            g.offsets
                .get(&(fetch.topic.clone(), fetch.partition))
                .copied()
        });
        Reply {
            found: offset.is_some(),
            offset: offset.unwrap_or(0),
            ..Reply::default()
        }
    }

    pub fn generation(&self, group: &str) -> u64 {
        self.groups.get(group).map_or(0, |g| g.generation)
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

    pub fn fetch(&self, fetch: &Fetch) -> io::Result<Reply> {
        let topic = self.topics.get(&fetch.topic);
        let Some(partition) = topic.and_then(|t| t.partitions.get(fetch.partition as usize)) else {
            return Ok(reject("unknown topic or partition"));
        };
        Ok(Reply {
            records: partition.records(fetch.offset, fetch.max as usize)?,
            ..Reply::default()
        })
    }

    pub fn state(&self) -> Vec<u8> {
        MachineSnapshot {
            includes_partition_records: false,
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
            groups: self
                .groups
                .iter()
                .map(|(name, group)| group.state(name))
                .collect(),
        }
        .encode_to_vec()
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

    pub fn compact(&mut self, now: u64) -> io::Result<()> {
        let (fsync, delay) = (self.config.log.fsync, self.config.tombstone_ms);
        for topic in self.topics.values_mut().filter(|t| t.compact) {
            for partition in &mut topic.partitions {
                if fsync == FsyncPolicy::Always {
                    partition.log.sync()?;
                }
                partition.log.compact(|payload| {
                    let record =
                        TopicRecord::decode(payload).expect("partitions hold encoded records");
                    let expired = record.value.is_empty() && record.time_ms + delay <= now;
                    (record.key, expired)
                })?;
            }
        }
        Ok(())
    }

    pub fn ship(&self, data: &[u8]) -> io::Result<Vec<u8>> {
        let mut snapshot = MachineSnapshot::decode(data)?;
        if snapshot.includes_partition_records {
            return Ok(data.to_vec());
        }
        snapshot.includes_partition_records = true;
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
                if snapshot.includes_partition_records {
                    log.reset(0)?;
                }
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
        self.groups = snapshot.groups.into_iter().map(Group::restore).collect();
        Ok(())
    }
}
