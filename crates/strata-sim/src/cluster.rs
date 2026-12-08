use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::io;
use std::str::FromStr;

use prost::Message;
use strata_broker::{BrokerConfig, Machine};
use strata_check::{Kind, Operation, Outcome};
use strata_core::{Disk, Network, NodeId, SplitMix64};
use strata_log::LogConfig;
use strata_proto::v1::command::Op;
use strata_proto::v1::raft_message::Message as RaftMessageKind;
use strata_proto::v1::{
    Command, CommitOffset, CreateTopic, Fetch, FetchOffset, Heartbeat, JoinGroup, LeaveGroup,
    Member, Membership, Produce, Put, RaftMessage, Reply, TopicRecord,
};
use strata_raft::{Input, Output, Raft, RaftConfig};

use crate::{DiskFaults, NetworkFaults, SimClock, SimDisk, SimEndpoint, SimNetwork};

const INITIAL_VOTERS: [NodeId; 3] = [1, 2, 3];
const CLIENTS: u64 = 3;
const KEYS: [&[u8]; 3] = [b"a", b"b", b"c"];
const RECORD_KEYS: [&[u8]; 4] = [b"k0", b"k1", b"k2", b"k3"];
const TOPICS: [(&str, u32, bool); 2] = [("events", 3, false), ("state", 2, true)];
const GROUP: &str = "g";
const MAX_DELAY_MS: u64 = 30;
const SETTLE_MS: u64 = 2000;
const CHECK_BUDGET: u64 = 10_000_000;

const SEND: u8 = 1;
const DELIVER: u8 = 2;
const CALL: u8 = 3;
const NOT_LEADER: u8 = 4;
const APPLY: u8 = 5;
const RETURN: u8 = 6;
const TIMEOUT: u8 = 7;
const CRASH: u8 = 8;
const RESTART: u8 = 9;
const PARTITION: u8 = 10;
const HEAL: u8 = 11;
const RETRY: u8 = 12;
const RESTORE: u8 = 13;
const MEMBERSHIP: u8 = 14;
const COMPACT: u8 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Delay,
    Faults,
    FsyncLies,
    Membership,
    Topics,
}

impl Profile {
    pub fn name(self) -> &'static str {
        match self {
            Self::Delay => "delay",
            Self::Faults => "faults",
            Self::FsyncLies => "fsync-lies",
            Self::Membership => "membership",
            Self::Topics => "topics",
        }
    }

    fn slots(self) -> u64 {
        if self == Self::Membership { 5 } else { 3 }
    }

    fn network_faults(self) -> NetworkFaults {
        match self {
            Self::Delay => NetworkFaults::default(),
            Self::Faults | Self::FsyncLies | Self::Membership | Self::Topics => NetworkFaults {
                drop_per_mille: 20,
                duplicate_per_mille: 20,
                spike_per_mille: 10,
            },
        }
    }

    fn disk_faults(self) -> DiskFaults {
        match self {
            Self::Delay => DiskFaults::default(),
            Self::Faults | Self::Membership | Self::Topics => DiskFaults {
                torn_writes: true,
                fsync_lie_per_mille: 0,
            },
            Self::FsyncLies => DiskFaults {
                torn_writes: true,
                fsync_lie_per_mille: 50,
            },
        }
    }
}

impl FromStr for Profile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        [
            Self::Delay,
            Self::Faults,
            Self::FsyncLies,
            Self::Membership,
            Self::Topics,
        ]
        .into_iter()
        .find(|profile| profile.name() == s)
        .ok_or_else(|| {
            format!("profile must be delay, faults, fsync-lies, membership or topics, got {s:?}")
        })
    }
}

#[derive(Clone, Copy)]
pub struct SimConfig {
    pub millis: u64,
    pub profile: Profile,
}

#[derive(Clone, Copy, Default)]
pub struct Stats {
    pub crashes: u64,
    pub partitions: u64,
    pub dropped: u64,
    pub duplicated: u64,
    pub completed: u64,
    pub indeterminate: u64,
    pub failed: u64,
    pub duplicates_suppressed: u64,
    pub snapshots: u64,
    pub install_snapshots: u64,
    pub membership_changes: u64,
    pub produced: u64,
    pub fetched: u64,
    pub commits_accepted: u64,
    pub commits_rejected: u64,
    pub compactions: u64,
    pub generations: u64,
}

pub struct Report {
    pub trace: Vec<u8>,
    pub history: Vec<Operation>,
    pub first_leader_ms: Option<u64>,
    pub stats: Stats,
    pub linearizability: Option<Outcome>,
    pub violation: Option<String>,
}

struct Node {
    id: NodeId,
    endpoint: SimEndpoint,
    raft: Option<Raft<SimDisk>>,
    parked: Option<SimDisk>,
    restart_at: u64,
    crash_by: Option<u64>,
    machine: Machine<SimDisk>,
    applied: u64,
}

#[derive(Clone)]
enum Query {
    Get(Vec<u8>),
    Fetch(Fetch),
    FetchOffset(FetchOffset),
}

enum Request {
    Propose(Op),
    Read {
        query: Query,
        read: u64,
        ready: Option<u64>,
    },
}

struct Pending {
    op_id: u64,
    operation: Option<Operation>,
    history: Option<usize>,
    sent: bool,
    request: Request,
    accepted_by: Option<usize>,
    deadline: u64,
    retries: u64,
}

struct Consumer {
    id: String,
    generation: u64,
    assignment: Vec<(String, u32)>,
    positions: BTreeMap<(String, u32), u64>,
    session_ms: u64,
    last_beat: u64,
}

struct Client {
    id: u64,
    op_id: u64,
    leader: usize,
    next_at: u64,
    pending: Option<Pending>,
    consumer: Option<Consumer>,
    incarnation: u64,
}

pub struct Simulation {
    seed: u64,
    config: SimConfig,
    raft_config: RaftConfig,
    broker_config: BrokerConfig,
    clock: SimClock,
    network: SimNetwork,
    rng: SplitMix64,
    nodes: Vec<Node>,
    clients: Vec<Client>,
    partition_until: Option<u64>,
    trace: Vec<u8>,
    leaders: BTreeMap<u64, NodeId>,
    committed: Vec<u64>,
    committed_configs: BTreeMap<u64, Membership>,
    max_commit: u64,
    canonical: Vec<Vec<u8>>,
    reference: Machine<SimDisk>,
    states: Vec<Vec<u8>>,
    history: Vec<Operation>,
    seen_ops: BTreeSet<(u64, u64)>,
    last_commits: BTreeMap<(String, String, u32), (u64, u64)>,
    committed_records: BTreeMap<(String, u32), Vec<TopicRecord>>,
    seq: u64,
    next_read: u64,
    first_leader_ms: Option<u64>,
    stats: Stats,
    changed: bool,
}

impl Simulation {
    pub fn new(seed: u64, config: SimConfig) -> Self {
        let mut master = SplitMix64::new(seed);
        let clock = SimClock::default();
        let network = SimNetwork::new(master.next_u64(), clock.clone(), MAX_DELAY_MS);
        network.set_faults(config.profile.network_faults());
        let raft_config = RaftConfig {
            seed: master.next_u64(),
            snapshot_every: 20 + master.next_u64() % 50,
            ..RaftConfig::default()
        };
        let mut rng = SplitMix64::new(master.next_u64());
        let broker_config = if config.profile == Profile::Topics {
            BrokerConfig {
                log: LogConfig {
                    segment_bytes: 256 + master.next_u64() % 768,
                    ..LogConfig::default()
                },
                tombstone_ms: 100 + master.next_u64() % 400,
            }
        } else {
            BrokerConfig::default()
        };
        let nodes = (1..=config.profile.slots())
            .map(|id| {
                let disk = SimDisk::with_faults(master.next_u64(), config.profile.disk_faults());
                Node {
                    id,
                    endpoint: network.endpoint(id),
                    machine: machine(&disk, broker_config),
                    raft: Some(
                        Raft::open(id, initial_voters(id), disk, raft_config)
                            .expect("open an empty SimDisk"),
                    ),
                    parked: None,
                    restart_at: 0,
                    crash_by: None,
                    applied: 0,
                }
            })
            .collect();
        let clients = (1..=CLIENTS)
            .map(|id| Client {
                id,
                op_id: 0,
                leader: rng.below(INITIAL_VOTERS.len() as u64) as usize,
                next_at: rng.below(100),
                pending: None,
                consumer: None,
                incarnation: 0,
            })
            .collect();
        Self {
            seed,
            config,
            raft_config,
            broker_config,
            clock,
            network,
            rng,
            nodes,
            clients,
            partition_until: None,
            trace: Vec::new(),
            leaders: BTreeMap::new(),
            committed: Vec::new(),
            committed_configs: BTreeMap::new(),
            max_commit: 0,
            canonical: Vec::new(),
            reference: machine(&SimDisk::default(), broker_config),
            states: Vec::new(),
            history: Vec::new(),
            seen_ops: BTreeSet::new(),
            last_commits: BTreeMap::new(),
            committed_records: BTreeMap::new(),
            seq: 0,
            next_read: 0,
            first_leader_ms: None,
            stats: Stats::default(),
            changed: false,
        }
    }

    pub fn run(mut self) -> Report {
        let violation = self.simulate().err();
        let linearizability = violation
            .is_none()
            .then(|| strata_check::check(&self.history, CHECK_BUDGET));
        let violation = violation.or_else(|| match &linearizability {
            Some(Outcome::Violation { key }) => Some(self.violation(
                self.config.millis,
                "linearizability",
                format!("key {}", String::from_utf8_lossy(key)),
            )),
            _ => None,
        });
        let network = self.network.stats();
        self.stats.generations = self.reference.generation(GROUP);
        self.stats.dropped = network.dropped;
        self.stats.duplicated = network.duplicated;
        Report {
            trace: self.trace,
            history: self.history,
            first_leader_ms: self.first_leader_ms,
            stats: self.stats,
            linearizability,
            violation,
        }
    }

    fn simulate(&mut self) -> Result<(), String> {
        let settle_at = self.config.millis - SETTLE_MS;
        for now in 0..self.config.millis {
            self.changed = false;
            if self.config.profile != Profile::Delay {
                if now < settle_at {
                    self.inject_faults(now)?;
                } else if now == settle_at {
                    self.settle(now);
                }
                self.restart_due(now)?;
            }
            for i in 0..self.nodes.len() {
                while let Some(envelope) = self.nodes[i].endpoint.recv() {
                    let message = RaftMessage::decode(envelope.payload.as_slice())
                        .expect("simulated network delivers encoded RaftMessage bytes");
                    self.record(
                        now,
                        envelope.to,
                        DELIVER,
                        &[&envelope.from.to_le_bytes(), &envelope.payload],
                    );
                    self.step(
                        now,
                        i,
                        Input::Message {
                            from: envelope.from,
                            message,
                        },
                    )?;
                }
            }
            for c in 0..self.clients.len() {
                self.drive_client(now, c, settle_at)?;
            }
            for i in 0..self.nodes.len() {
                self.step(now, i, Input::Tick)?;
            }
            if self.config.profile == Profile::Topics {
                for i in 0..self.nodes.len() {
                    if self.nodes[i].raft.is_some() && self.rng.below(300) == 0 {
                        self.compact(now, i)?;
                    }
                }
            }
            if self.changed {
                self.check_safety(now)?;
            }
            self.clock.advance(1);
        }
        for client in &mut self.clients {
            match client.pending.take() {
                Some(Pending { sent: true, .. }) => self.stats.indeterminate += 1,
                Some(_) => self.stats.failed += 1,
                None => {}
            }
        }
        self.check_liveness()
    }

    fn compact(&mut self, now: u64, i: usize) -> Result<(), String> {
        let id = self.nodes[i].id;
        self.record(now, id, COMPACT, &[]);
        self.stats.compactions += 1;
        self.changed = true;
        if let Err(err) = self.nodes[i].machine.compact(now) {
            return self.disk_error(now, i, err);
        }
        self.check_partitions(now, i, false)
    }

    fn violation(&self, now: u64, property: &str, detail: impl Display) -> String {
        format!(
            "seed {} profile {}: {property}: {detail} at {now} ms",
            self.seed,
            self.config.profile.name()
        )
    }

    fn record(&mut self, now: u64, node: NodeId, kind: u8, parts: &[&[u8]]) {
        self.seq += 1;
        let len: usize = parts.iter().map(|part| part.len()).sum();
        self.trace.extend_from_slice(&now.to_le_bytes());
        self.trace.extend_from_slice(&node.to_le_bytes());
        self.trace.push(kind);
        self.trace.extend_from_slice(&(len as u32).to_le_bytes());
        for part in parts {
            self.trace.extend_from_slice(part);
        }
    }

    fn inject_faults(&mut self, now: u64) -> Result<(), String> {
        let slots = self.nodes.len() as u64;
        match self.partition_until {
            Some(until) if now >= until => self.heal(now),
            None if self.rng.below(1500) == 0 => {
                let isolated = match self.current_leader() {
                    Some(l) if self.rng.below(3) > 0 => l as u64,
                    _ => self.rng.below(slots + 1),
                };
                let groups: Vec<Vec<NodeId>> = if isolated == slots {
                    (1..=slots).map(|id| vec![id]).collect()
                } else {
                    let alone = isolated + 1;
                    vec![vec![alone], (1..=slots).filter(|&id| id != alone).collect()]
                };
                let groups: Vec<&[NodeId]> = groups.iter().map(Vec::as_slice).collect();
                self.network.partition(&groups);
                self.partition_until = Some(now + 200 + self.rng.below(1800));
                self.stats.partitions += 1;
                self.record(now, 0, PARTITION, &[&isolated.to_le_bytes()]);
            }
            _ => {}
        }
        let quiet = self
            .nodes
            .iter()
            .all(|node| node.raft.is_some() && node.crash_by.is_none());
        if quiet && self.rng.below(1500) == 0 {
            let i = self.rng.below(slots) as usize;
            if self.rng.below(2) == 0 {
                self.crash(now, i);
            } else {
                let ops = self.rng.below(3);
                self.nodes[i].crash_by = Some(now + 200);
                self.nodes[i]
                    .raft
                    .as_mut()
                    .expect("quiet means up")
                    .disk_mut()
                    .fail_after(ops);
            }
        }
        for i in 0..self.nodes.len() {
            if self.nodes[i].crash_by.is_some_and(|by| now >= by) {
                self.crash(now, i);
            }
        }
        if self.config.profile == Profile::Membership && self.rng.below(1000) == 0 {
            self.change_membership(now)?;
        }
        Ok(())
    }

    fn change_membership(&mut self, now: u64) -> Result<(), String> {
        let Some(l) = self.current_leader() else {
            return Ok(());
        };
        let leader = self.nodes[l].raft.as_ref().expect("leaders are up");
        let current: BTreeSet<NodeId> = leader
            .committed_membership()
            .1
            .voters
            .iter()
            .map(|m| m.id)
            .collect();
        let before = leader.membership().clone();
        let spares: Vec<NodeId> = (1..=self.nodes.len() as u64)
            .filter(|id| !current.contains(id))
            .collect();
        let mut voters = current.clone();
        if self.rng.below(2) == 0 && !spares.is_empty() {
            voters.insert(spares[self.rng.below(spares.len() as u64) as usize]);
        }
        if self.rng.below(2) == 0 {
            let victim = if self.rng.below(3) == 0 {
                self.nodes[l].id
            } else {
                *current
                    .iter()
                    .nth(self.rng.below(current.len() as u64) as usize)
                    .expect("index is below the length")
            };
            voters.remove(&victim);
        }
        if voters == current || !(3..=5).contains(&voters.len()) {
            return Ok(());
        }
        let ids: Vec<NodeId> = voters.into_iter().collect();
        let id = self.nodes[l].id;
        let encoded: Vec<u8> = ids.iter().flat_map(|id| id.to_le_bytes()).collect();
        self.record(now, id, MEMBERSHIP, &[&encoded]);
        self.step(now, l, Input::ChangeMembership(members_of(&ids)))?;
        if self.nodes[l]
            .raft
            .as_ref()
            .is_some_and(|raft| *raft.membership() != before)
        {
            self.stats.membership_changes += 1;
        }
        Ok(())
    }

    fn current_leader(&self) -> Option<usize> {
        (0..self.nodes.len())
            .filter_map(|i| {
                let raft = self.nodes[i].raft.as_ref()?;
                raft.is_leader().then_some((raft.term(), i))
            })
            .max()
            .map(|(_, i)| i)
    }

    fn heal(&mut self, now: u64) {
        self.network.heal();
        self.partition_until = None;
        self.record(now, 0, HEAL, &[]);
    }

    fn settle(&mut self, now: u64) {
        if self.partition_until.is_some() {
            self.heal(now);
        }
        self.network.set_faults(NetworkFaults::default());
        for i in 0..self.nodes.len() {
            if self.nodes[i].crash_by.is_some() {
                self.crash(now, i);
            }
            let node = &mut self.nodes[i];
            node.restart_at = node.restart_at.min(now);
            if let Some(raft) = node.raft.as_mut() {
                raft.disk_mut().set_faults(DiskFaults::default());
            }
            if let Some(disk) = node.parked.as_mut() {
                disk.set_faults(DiskFaults::default());
            }
        }
    }

    fn crash(&mut self, now: u64, i: usize) {
        let restart_at = now + 100 + self.rng.below(1400);
        let node = &mut self.nodes[i];
        let mut disk = node.raft.take().expect("only up nodes crash").into_disk();
        disk.crash();
        node.parked = Some(disk);
        node.restart_at = restart_at;
        node.crash_by = None;
        self.network.set_down(node.id, true);
        self.stats.crashes += 1;
        self.changed = true;
        let id = node.id;
        self.record(now, id, CRASH, &[]);
    }

    fn restart_due(&mut self, now: u64) -> Result<(), String> {
        for i in 0..self.nodes.len() {
            let node = &mut self.nodes[i];
            if node.restart_at > now {
                continue;
            }
            let Some(disk) = node.parked.take() else {
                continue;
            };
            let id = node.id;
            node.machine = machine(&disk, self.broker_config);
            let raft = Raft::open(id, initial_voters(id), disk, self.raft_config)
                .map_err(|err| self.violation(now, "recovery", format!("node {id}: {err}")))?;
            let node = &mut self.nodes[i];
            node.raft = Some(raft);
            node.applied = 0;
            self.network.set_down(id, false);
            self.changed = true;
            self.record(now, id, RESTART, &[]);
        }
        Ok(())
    }

    fn drive_client(&mut self, now: u64, c: usize, settle_at: u64) -> Result<(), String> {
        let client = &self.clients[c];
        if client.pending.is_none() {
            if now < client.next_at || now >= settle_at {
                return Ok(());
            }
            self.start_op(now, c);
        }
        let client = &mut self.clients[c];
        let pending = client.pending.as_ref().expect("started above");
        if now >= pending.deadline {
            client.leader = (client.leader + 1) % self.nodes.len();
            self.retry_or_give_up(now, c);
            return Ok(());
        }
        if let Some(i) = pending.accepted_by {
            if let Request::Read {
                query,
                ready: Some(index),
                ..
            } = &pending.request
                && self.nodes[i].raft.is_some()
                && self.nodes[i].applied >= *index
            {
                let query = query.clone();
                self.answer(now, c, i, query)?;
            }
            return Ok(());
        }
        let target = client.leader;
        if self.nodes[target].raft.is_none() {
            client.leader = (target + 1) % self.nodes.len();
            return Ok(());
        }
        let id = client.id;
        let pending = client.pending.as_mut().expect("started above");
        pending.accepted_by = Some(target);
        let input = match &mut pending.request {
            Request::Propose(op) => {
                let command = Command {
                    client_id: id,
                    op_id: pending.op_id,
                    op: Some(op.clone()),
                    now_ms: now,
                };
                Input::Propose(vec![command.encode_to_vec()])
            }
            Request::Read { read, ready, .. } => {
                self.next_read += 1;
                *read = self.next_read;
                *ready = None;
                Input::Read(*read)
            }
        };
        let first_attempt = !pending.sent;
        pending.sent = true;
        if let Some(operation) = pending.operation.take() {
            pending.history = Some(self.history.len());
            self.history.push(operation);
        }
        let Some(hint) = self.step(now, target, input)? else {
            return Ok(());
        };
        let client = &mut self.clients[c];
        if let Some(pending) = client.pending.as_mut()
            && first_attempt
        {
            pending.sent = false;
            if pending.history.take().is_some() {
                pending.operation = self.history.pop();
            }
        }
        client.leader = hint.map_or((target + 1) % self.nodes.len(), |id| id as usize - 1);
        let id = client.id;
        self.record(now, id, NOT_LEADER, &[&(target as u64 + 1).to_le_bytes()]);
        if self.clients[c].pending.is_some() {
            self.retry_or_give_up(now, c);
        }
        Ok(())
    }

    fn retry_or_give_up(&mut self, now: u64, c: usize) {
        let deadline = now + 400 + self.rng.below(201);
        let client = &mut self.clients[c];
        let id = client.id;
        let pending = client
            .pending
            .as_mut()
            .expect("only pending ops are retried");
        if pending.retries > 0 {
            pending.retries -= 1;
            pending.accepted_by = None;
            pending.deadline = deadline;
            self.record(now, id, RETRY, &[]);
        } else {
            if pending.sent {
                self.stats.indeterminate += 1;
            } else {
                self.stats.failed += 1;
            }
            client.pending = None;
            client.next_at = now + self.rng.below(20);
            self.record(now, id, TIMEOUT, &[]);
        }
    }

    fn start_op(&mut self, now: u64, c: usize) {
        self.clients[c].op_id += 1;
        let (request, checked) = if self.config.profile == Profile::Topics && self.rng.below(3) > 0
        {
            self.broker_op(now, c)
        } else {
            self.kv_op(c)
        };
        let deadline = now + 400 + self.rng.below(201);
        let retries = self.rng.below(4);
        let (id, op_id) = (self.clients[c].id, self.clients[c].op_id);
        let key = checked.as_ref().map_or(Vec::new(), |(key, _)| key.clone());
        self.record(now, id, CALL, &[&key]);
        let operation = checked.map(|(key, kind)| Operation {
            client: id,
            call: self.seq,
            ret: None,
            key,
            kind,
        });
        self.clients[c].pending = Some(Pending {
            op_id,
            operation,
            history: None,
            sent: false,
            request,
            accepted_by: None,
            deadline,
            retries,
        });
    }

    fn kv_op(&mut self, c: usize) -> (Request, Option<(Vec<u8>, Kind)>) {
        let key = KEYS[self.rng.below(KEYS.len() as u64) as usize].to_vec();
        let puts_in = if self.partition_until.is_some() { 8 } else { 2 };
        if self.rng.below(puts_in) > 0 {
            let read = Request::Read {
                query: Query::Get(key.clone()),
                read: 0,
                ready: None,
            };
            return (read, Some((key, Kind::Get(None))));
        }
        let client = &self.clients[c];
        let value = format!("{}.{}", client.id, client.op_id).into_bytes();
        let put = Put {
            key: key.clone(),
            value: value.clone(),
        };
        (
            Request::Propose(Op::Put(put)),
            Some((key, Kind::Put(value))),
        )
    }

    fn broker_op(&mut self, now: u64, c: usize) -> (Request, Option<(Vec<u8>, Kind)>) {
        let roll = self.rng.below(30);
        let pick = self.rng.next_u64();
        let client = &mut self.clients[c];
        let Some(consumer) = &client.consumer else {
            return match roll {
                0..3 => self.create_topic(pick),
                3..12 => self.join(c, pick),
                _ => self.produce(c, pick),
            };
        };
        let group = GROUP.to_string();
        let member = consumer.id.clone();
        if now >= consumer.last_beat + consumer.session_ms / 3 {
            let beat = Heartbeat { group, member };
            return (Request::Propose(Op::Heartbeat(beat)), None);
        }
        let owned = consumer
            .assignment
            .get(pick as usize % consumer.assignment.len().max(1));
        match (roll, owned) {
            (0, _) => (
                Request::Propose(Op::LeaveGroup(LeaveGroup { group, member })),
                None,
            ),
            (1, _) => {
                client.consumer = None;
                client.incarnation += 1;
                self.produce(c, pick)
            }
            (2..8, _) | (_, None) => self.produce(c, pick),
            (_, Some((topic, partition))) => {
                let (topic, partition) = (topic.clone(), *partition);
                let key = format!("{GROUP}/{topic}/{partition}").into_bytes();
                match consumer.positions.get(&(topic.clone(), partition)) {
                    None => {
                        let fetch = FetchOffset {
                            group,
                            topic,
                            partition,
                        };
                        let query = Query::FetchOffset(fetch);
                        let read = Request::Read {
                            query,
                            read: 0,
                            ready: None,
                        };
                        (read, Some((key, Kind::Get(None))))
                    }
                    Some(&offset) if pick.is_multiple_of(2) => {
                        let fetch = Fetch {
                            topic,
                            partition,
                            offset,
                            max: 5,
                        };
                        let read = Request::Read {
                            query: Query::Fetch(fetch),
                            read: 0,
                            ready: None,
                        };
                        (read, None)
                    }
                    Some(&offset) => {
                        let commit = CommitOffset {
                            group,
                            generation: consumer.generation,
                            member,
                            topic,
                            partition,
                            offset,
                        };
                        let value = offset.to_string().into_bytes();
                        let propose = Request::Propose(Op::CommitOffset(commit));
                        (propose, Some((key, Kind::Put(value))))
                    }
                }
            }
        }
    }

    fn create_topic(&self, pick: u64) -> (Request, Option<(Vec<u8>, Kind)>) {
        let (name, partitions, compact) = TOPICS[pick as usize % TOPICS.len()];
        let create = CreateTopic {
            name: name.to_string(),
            partitions,
            compact,
        };
        (Request::Propose(Op::CreateTopic(create)), None)
    }

    fn join(&mut self, c: usize, pick: u64) -> (Request, Option<(Vec<u8>, Kind)>) {
        let client = &self.clients[c];
        let join = JoinGroup {
            group: GROUP.to_string(),
            member: format!("c{}-{}", client.id, client.incarnation),
            topics: TOPICS.iter().map(|(name, ..)| name.to_string()).collect(),
            session_timeout_ms: 300 + pick % 700,
        };
        (Request::Propose(Op::JoinGroup(join)), None)
    }

    fn produce(&mut self, c: usize, pick: u64) -> (Request, Option<(Vec<u8>, Kind)>) {
        let (topic, partitions, _) = TOPICS[pick as usize % TOPICS.len()];
        let partition = (self.rng.below(2) == 0).then(|| self.rng.below(partitions.into()) as u32);
        let key = RECORD_KEYS[self.rng.below(RECORD_KEYS.len() as u64) as usize].to_vec();
        let client = &self.clients[c];
        let values = (0..1 + self.rng.below(3))
            .map(|j| {
                let tombstone = self.rng.below(8) == 0;
                let value = format!("{}.{}.{j}", client.id, client.op_id);
                if tombstone {
                    Vec::new()
                } else {
                    value.into_bytes()
                }
            })
            .collect();
        let produce = Produce {
            topic: topic.to_string(),
            partition,
            key,
            values,
        };
        (Request::Propose(Op::Produce(produce)), None)
    }

    fn step(&mut self, now: u64, i: usize, input: Input) -> Result<Option<Option<NodeId>>, String> {
        let is_tick = input == Input::Tick;
        let Some(raft) = self.nodes[i].raft.as_mut() else {
            return Ok(None);
        };
        let outputs = match raft.step(now, input) {
            Ok(outputs) => outputs,
            Err(err) => return self.disk_error(now, i, err).map(|()| None),
        };
        self.changed |= !is_tick || !outputs.is_empty();
        let id = self.nodes[i].id;
        let mut not_leader = None;
        for output in outputs {
            if self.nodes[i].raft.is_none() {
                return Ok(None);
            }
            match output {
                Output::Send { to, mut message } => {
                    if let Some(RaftMessageKind::InstallSnapshot(install)) = &mut message.message {
                        self.stats.install_snapshots += 1;
                        match self.nodes[i].machine.ship(&install.data) {
                            Ok(data) => install.data = data,
                            Err(err) => return self.disk_error(now, i, err).map(|()| None),
                        }
                    }
                    let bytes = message.encode_to_vec();
                    self.record(now, id, SEND, &[&to.to_le_bytes(), &bytes]);
                    self.nodes[i].endpoint.send(to, bytes);
                }
                Output::Apply { index, data } => self.apply(now, i, index, data)?,
                Output::Restore { index, data } => self.restore(now, i, index, &data)?,
                Output::NotLeader { leader } => not_leader = Some(leader),
                Output::ChangeRefused => {}
                Output::ReadReady { id, index } => self.read_ready(i, id, index),
            }
        }
        let node = &mut self.nodes[i];
        if let Some(raft) = &node.raft
            && node.applied >= raft.snapshot_index() + self.raft_config.snapshot_every
        {
            let index = node.applied;
            let data = match node.machine.snapshot() {
                Ok(data) => data,
                Err(err) => return self.disk_error(now, i, err).map(|()| None),
            };
            self.stats.snapshots += 1;
            self.step(now, i, Input::Snapshot { index, data })?;
        }
        Ok(not_leader)
    }

    fn disk_error(&mut self, now: u64, i: usize, err: io::Error) -> Result<(), String> {
        if self.nodes[i].crash_by.is_none() {
            return Err(self.violation(now, "disk", err));
        }
        self.crash(now, i);
        Ok(())
    }

    fn restore(&mut self, now: u64, i: usize, index: u64, data: &[u8]) -> Result<(), String> {
        let id = self.nodes[i].id;
        self.record(now, id, RESTORE, &[&index.to_le_bytes()]);
        let node = &mut self.nodes[i];
        if let Err(err) = node.machine.restore(data) {
            return self.disk_error(now, i, err);
        }
        node.applied = index;
        self.check_state(now, i)?;
        self.check_partitions(now, i, false)
    }

    fn check_state(&self, now: u64, i: usize) -> Result<(), String> {
        let node = &self.nodes[i];
        if self.states.get(node.applied as usize - 1) != Some(&node.machine.state()) {
            return Err(self.violation(
                now,
                "applied-state",
                format!(
                    "node {} differs from a full replay at index {}",
                    node.id, node.applied
                ),
            ));
        }
        Ok(())
    }

    fn apply(&mut self, now: u64, i: usize, index: u64, data: Vec<u8>) -> Result<(), String> {
        let id = self.nodes[i].id;
        self.record(now, id, APPLY, &[&index.to_le_bytes(), &data]);
        if index != self.nodes[i].applied + 1 {
            return Err(self.violation(
                now,
                "apply-order",
                format!("node {id} applied index {index}"),
            ));
        }
        match self.canonical.get(index as usize - 1) {
            Some(entry) if *entry != data => {
                return Err(self.violation(
                    now,
                    "state-machine-safety",
                    format!("node {id} applied a different entry at index {index}"),
                ));
            }
            Some(_) => {}
            None => self.apply_canonical(now, index, &data)?,
        }
        let reply = match self.nodes[i].machine.apply(index, &data) {
            Ok(reply) => reply,
            Err(err) => return self.disk_error(now, i, err),
        };
        let command = Command::decode(data.as_slice()).expect("log entries are encoded commands");
        self.nodes[i].applied = index;
        self.check_state(now, i)?;
        if let Some(Op::Produce(produce)) = &command.op
            && reply.error.is_empty()
        {
            let end = reply.offset + produce.values.len() as u64;
            self.check_records(now, i, &produce.topic, reply.partition, reply.offset..end)?;
        }
        let completes = |client: &Client| {
            client
                .pending
                .as_ref()
                .is_some_and(|p| p.op_id == command.op_id && p.accepted_by == Some(i))
        };
        if let Some(c) = command
            .client_id
            .checked_sub(1)
            .map(|c| c as usize)
            .filter(|&c| self.clients.get(c).is_some_and(completes))
        {
            self.finish_proposal(now, c, command.op, reply)?;
        }
        Ok(())
    }

    fn apply_canonical(&mut self, now: u64, index: u64, data: &[u8]) -> Result<(), String> {
        let command = Command::decode(data).expect("log entries are encoded commands");
        if matches!(command.op, Some(Op::Put(_)))
            && !self.seen_ops.insert((command.client_id, command.op_id))
        {
            self.stats.duplicates_suppressed += 1;
        }
        let reply = self
            .reference
            .apply(index, data)
            .expect("the reference disk has no faults");
        self.states.push(self.reference.state());
        self.canonical.push(data.to_vec());
        if !reply.error.is_empty() {
            return Ok(());
        }
        match command.op {
            Some(Op::Produce(produce)) => {
                let fetch = Fetch {
                    topic: produce.topic.clone(),
                    partition: reply.partition,
                    offset: reply.offset,
                    max: produce.values.len() as u32,
                };
                let written = self.reference.fetch(&fetch).expect("no faults").records;
                let records = self
                    .committed_records
                    .entry((produce.topic, reply.partition))
                    .or_default();
                records.extend(written);
            }
            Some(Op::CommitOffset(commit)) => {
                let generation = self.reference.generation(&commit.group);
                let key = (commit.group, commit.topic, commit.partition);
                if let Some(&(previous, offset)) = self.last_commits.get(&key)
                    && previous == generation
                    && commit.offset < offset
                {
                    let (group, topic, partition) = key;
                    return Err(self.violation(
                        now,
                        "offset-regression",
                        format!(
                            "group {group} {topic}/{partition} moved from {offset} to {} in generation {generation}",
                            commit.offset
                        ),
                    ));
                }
                self.last_commits.insert(key, (generation, commit.offset));
            }
            _ => {}
        }
        Ok(())
    }

    fn finish_proposal(
        &mut self,
        now: u64,
        c: usize,
        op: Option<Op>,
        reply: Reply,
    ) -> Result<(), String> {
        let accepted = reply.error.is_empty();
        let client = &mut self.clients[c];
        match op {
            Some(Op::Produce(produce)) if accepted => {
                let written = self
                    .committed_records
                    .get(&(produce.topic.clone(), reply.partition))
                    .and_then(|records| {
                        records
                            .get(reply.offset as usize..)?
                            .get(..produce.values.len())
                    });
                let acked = written.is_some_and(|written| {
                    written
                        .iter()
                        .zip(&produce.values)
                        .all(|(r, value)| r.key == produce.key && r.value == *value)
                });
                if !acked {
                    return Err(self.violation(
                        now,
                        "produce-ack",
                        format!(
                            "{}/{} offset {} does not hold the acknowledged records",
                            produce.topic, reply.partition, reply.offset
                        ),
                    ));
                }
                self.stats.produced += produce.values.len() as u64;
            }
            Some(Op::JoinGroup(join)) if accepted => {
                client.consumer = Some(Consumer {
                    id: join.member,
                    generation: reply.generation,
                    assignment: assigned(&reply),
                    positions: BTreeMap::new(),
                    session_ms: join.session_timeout_ms,
                    last_beat: now,
                });
            }
            Some(Op::Heartbeat(_)) if accepted => {
                if let Some(consumer) = client.consumer.as_mut() {
                    if consumer.generation != reply.generation {
                        consumer.positions.clear();
                    }
                    consumer.generation = reply.generation;
                    consumer.assignment = assigned(&reply);
                    consumer.last_beat = now;
                }
            }
            Some(Op::Heartbeat(_) | Op::LeaveGroup(_)) => client.consumer = None,
            Some(Op::CommitOffset(_)) if accepted => self.stats.commits_accepted += 1,
            Some(Op::CommitOffset(_)) => {
                self.stats.commits_rejected += 1;
                // An earlier attempt of a retried commit may still have been accepted.
                client.pending.as_mut().expect("pending").history = None;
            }
            _ => {}
        }
        self.complete(now, c, None);
        Ok(())
    }

    fn answer(&mut self, now: u64, c: usize, i: usize, query: Query) -> Result<(), String> {
        let machine = &self.nodes[i].machine;
        let read = match query {
            Query::Get(key) => Some(machine.kv().get(&key).cloned()),
            Query::FetchOffset(fetch) => {
                let reply = machine.fetch_offset(&fetch);
                let offset = reply.found.then_some(reply.offset);
                self.set_position(c, (fetch.topic, fetch.partition), offset.unwrap_or(0));
                Some(offset.map(|offset| offset.to_string().into_bytes()))
            }
            Query::Fetch(fetch) => {
                let records = machine
                    .fetch(&fetch)
                    .map_err(|err| self.violation(now, "disk", err))?
                    .records;
                let committed = self
                    .committed_records
                    .get(&(fetch.topic.clone(), fetch.partition));
                if let Some(record) = records
                    .iter()
                    .find(|r| committed.and_then(|c| c.get(r.offset as usize)) != Some(r))
                {
                    return Err(self.violation(
                        now,
                        "fetch",
                        format!(
                            "node {} served {}/{} offset {} that is not the committed record",
                            self.nodes[i].id, fetch.topic, fetch.partition, record.offset
                        ),
                    ));
                }
                self.stats.fetched += records.len() as u64;
                if let Some(last) = records.last() {
                    self.set_position(c, (fetch.topic, fetch.partition), last.offset + 1);
                }
                None
            }
        };
        self.complete(now, c, read);
        Ok(())
    }

    fn set_position(&mut self, c: usize, partition: (String, u32), offset: u64) {
        if let Some(consumer) = self.clients[c].consumer.as_mut()
            && consumer.assignment.contains(&partition)
        {
            consumer.positions.insert(partition, offset);
        }
    }

    fn check_partitions(&self, now: u64, i: usize, end: bool) -> Result<(), String> {
        for (topic, partitions, _) in TOPICS {
            for partition in 0..partitions {
                let committed = self
                    .committed_records
                    .get(&(topic.to_string(), partition))
                    .map_or(0, Vec::len) as u64;
                let request = Fetch {
                    topic: topic.to_string(),
                    partition,
                    offset: 0,
                    max: u32::MAX,
                };
                let records = self.nodes[i]
                    .machine
                    .fetch(&request)
                    .map_err(|err| self.violation(now, "disk", err))?
                    .records;
                let bound = if end {
                    committed
                } else {
                    records.last().map_or(0, |r| r.offset + 1)
                };
                self.check_records(now, i, topic, partition, 0..bound)?;
            }
        }
        Ok(())
    }

    fn check_records(
        &self,
        now: u64,
        i: usize,
        topic: &str,
        partition: u32,
        range: std::ops::Range<u64>,
    ) -> Result<(), String> {
        let request = Fetch {
            topic: topic.to_string(),
            partition,
            offset: range.start,
            max: (range.end - range.start) as u32,
        };
        let records = self.nodes[i]
            .machine
            .fetch(&request)
            .map_err(|err| self.violation(now, "disk", err))?
            .records;
        let empty = Vec::new();
        let committed = self
            .committed_records
            .get(&(topic.to_string(), partition))
            .unwrap_or(&empty);
        let compact = TOPICS
            .iter()
            .any(|&(name, _, compact)| name == topic && compact);
        let mut newest = None;
        let mut present = records.iter().peekable();
        for offset in range {
            let expected = committed.get(offset as usize);
            let fault = match (present.next_if(|r| r.offset == offset), expected) {
                (Some(record), Some(expected)) if record == expected => continue,
                (None, Some(expected)) => {
                    let newest: &BTreeMap<&[u8], u64> = newest.get_or_insert_with(|| {
                        committed
                            .iter()
                            .map(|r| (r.key.as_slice(), r.offset))
                            .collect()
                    });
                    let superseded = newest[expected.key.as_slice()] > offset;
                    let expired = expected.value.is_empty()
                        && expected.time_ms + self.broker_config.tombstone_ms <= now;
                    if compact && (superseded || expired) {
                        continue;
                    }
                    ("compaction", "lacks")
                }
                _ => ("partition-records", "holds a different record at"),
            };
            return Err(self.violation(
                now,
                fault.0,
                format!(
                    "node {} {} {topic}/{partition} offset {offset}",
                    self.nodes[i].id, fault.1
                ),
            ));
        }
        Ok(())
    }

    fn read_ready(&mut self, i: usize, id: u64, index: u64) {
        for client in &mut self.clients {
            if let Some(Pending {
                accepted_by: Some(at),
                request: Request::Read { read, ready, .. },
                ..
            }) = client.pending.as_mut()
                && *at == i
                && *read == id
            {
                *ready = Some(index);
            }
        }
    }

    fn complete(&mut self, now: u64, c: usize, read: Option<Option<Vec<u8>>>) {
        let next_at = now + self.rng.below(20);
        let client = &mut self.clients[c];
        let pending = client.pending.take().expect("only pending ops complete");
        client.next_at = next_at;
        let id = client.id;
        self.record(now, id, RETURN, &[]);
        if let Some(index) = pending.history {
            let operation = &mut self.history[index];
            operation.ret = Some(self.seq);
            if let (Kind::Get(value), Some(read)) = (&mut operation.kind, read) {
                *value = read;
            }
        }
        self.stats.completed += 1;
    }

    fn check_safety(&mut self, now: u64) -> Result<(), String> {
        let up: Vec<(NodeId, &Raft<SimDisk>)> = self
            .nodes
            .iter()
            .filter_map(|node| node.raft.as_ref().map(|raft| (node.id, raft)))
            .collect();
        for &(id, raft) in &up {
            if raft.is_leader() {
                let leader = *self.leaders.entry(raft.term()).or_insert(id);
                if leader != id {
                    return Err(self.violation(
                        now,
                        "election-safety",
                        format!("nodes {leader} and {id} both lead term {}", raft.term()),
                    ));
                }
                self.first_leader_ms.get_or_insert(now);
            }
        }
        for (a, &(x_id, x)) in up.iter().enumerate() {
            for &(y_id, y) in &up[a + 1..] {
                let low = x.snapshot_index().max(y.snapshot_index()) + 1;
                let high = last_index(x).min(last_index(y));
                let same = |i| term_of(x, i) == term_of(y, i);
                if let Some(last) = (low..=high).rev().find(|&i| same(i))
                    && (low..last).any(|i| !same(i))
                {
                    return Err(self.violation(
                        now,
                        "log-matching",
                        format!(
                            "nodes {x_id} and {y_id} match at index {last} but differ before it"
                        ),
                    ));
                }
            }
        }
        for &(id, raft) in &up {
            let (snapshot, commit) = (raft.snapshot_index(), raft.commit_index());
            self.max_commit = self.max_commit.max(commit);
            if commit > last_index(raft) {
                return Err(self.violation(
                    now,
                    "committed-entry-stability",
                    format!("node {id} lost committed entries"),
                ));
            }
            if self.committed.len() < commit as usize {
                self.committed.resize(commit as usize, 0);
            }
            let known = std::iter::once((snapshot, raft.snapshot_term()))
                .filter(|&(index, _)| index > 0)
                .chain((snapshot + 1..=commit).map(|i| (i, term_of(raft, i))));
            for (index, term) in known {
                let slot = &mut self.committed[index as usize - 1];
                if *slot != 0 && *slot != term {
                    return Err(self.violation(
                        now,
                        "committed-entry-stability",
                        format!("node {id} changed the committed entry at index {index}"),
                    ));
                }
                *slot = term;
            }
        }
        for &(id, raft) in &up {
            let (index, membership) = raft.committed_membership();
            if index == 0 {
                continue;
            }
            let agreed = self
                .committed_configs
                .entry(index)
                .or_insert_with(|| membership.clone());
            if agreed != membership {
                return Err(self.violation(
                    now,
                    "membership-agreement",
                    format!("node {id} committed a different config at index {index}"),
                ));
            }
        }
        if let Some(&(id, raft)) = up
            .iter()
            .find(|(_, raft)| raft.snapshot_index() > self.max_commit)
        {
            return Err(self.violation(
                now,
                "snapshot-coverage",
                format!(
                    "node {id} has a snapshot at uncommitted index {}",
                    raft.snapshot_index()
                ),
            ));
        }
        Ok(())
    }

    fn check_liveness(&self) -> Result<(), String> {
        let end = self.config.millis;
        let Some(l) = self.current_leader() else {
            return Err(self.violation(
                end,
                "liveness",
                "no leader at the end of the settle window",
            ));
        };
        let leader = &self.nodes[l];
        let voters = &leader
            .raft
            .as_ref()
            .expect("leaders are up")
            .membership()
            .voters;
        for voter in voters {
            let i = voter.id as usize - 1;
            let node = &self.nodes[i];
            self.check_partitions(end, i, true)?;
            if (node.applied, node.machine.state()) != (leader.applied, leader.machine.state()) {
                return Err(self.violation(
                    end,
                    "liveness",
                    format!(
                        "voter {} applied {} entries, leader {} applied {}",
                        node.id, node.applied, leader.id, leader.applied
                    ),
                ));
            }
        }
        Ok(())
    }
}

fn initial_voters(id: NodeId) -> Vec<Member> {
    if INITIAL_VOTERS.contains(&id) {
        members_of(&INITIAL_VOTERS)
    } else {
        Vec::new()
    }
}

fn machine(disk: &SimDisk, config: BrokerConfig) -> Machine<SimDisk> {
    let topics = disk.scoped("topics").expect("SimDisk scopes never fail");
    Machine::new(topics, config)
}

fn assigned(reply: &Reply) -> Vec<(String, u32)> {
    reply
        .assignment
        .iter()
        .map(|a| (a.topic.clone(), a.partition))
        .collect()
}

fn members_of(ids: &[NodeId]) -> Vec<Member> {
    ids.iter()
        .map(|&id| Member {
            id,
            addr: String::new(),
        })
        .collect()
}

fn last_index(raft: &Raft<SimDisk>) -> u64 {
    raft.snapshot_index() + raft.log_terms().len() as u64
}

fn term_of(raft: &Raft<SimDisk>, index: u64) -> u64 {
    raft.log_terms()[(index - raft.snapshot_index() - 1) as usize]
}
