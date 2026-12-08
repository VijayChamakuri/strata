use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use strata_core::{Network, NodeId, SplitMix64};
use strata_proto::v1::RaftMessage;
use strata_raft::{Input, Output, Raft, RaftConfig};

use crate::{SimClock, SimDisk, SimEndpoint, SimNetwork};

const NODES: [NodeId; 3] = [1, 2, 3];
const MAX_DELAY_MS: u64 = 30;
const SETTLE_MS: u64 = 1000;

const SEND: u8 = 1;
const DELIVER: u8 = 2;
const PROPOSE: u8 = 3;
const NO_LEADER: u8 = 4;
const APPLY: u8 = 5;

#[derive(Debug, Clone, Copy)]
pub struct SimConfig {
    pub millis: u64,
    pub proposals: u64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            millis: 5000,
            proposals: 20,
        }
    }
}

#[derive(Debug)]
pub struct Report {
    pub trace: Vec<u8>,
    pub first_leader_ms: u64,
}

struct Node {
    id: NodeId,
    endpoint: SimEndpoint,
    raft: Raft<SimDisk>,
    applied: Vec<(u64, Vec<u8>)>,
}

pub struct Simulation {
    seed: u64,
    millis: u64,
    clock: SimClock,
    nodes: Vec<Node>,
    proposal_times: Vec<u64>,
    trace: Vec<u8>,
    leaders: BTreeMap<u64, NodeId>,
    committed: Vec<u64>,
    accepted: Vec<Vec<u8>>,
    first_leader_ms: Option<u64>,
}

impl Simulation {
    pub fn new(seed: u64, config: SimConfig) -> Self {
        let mut rng = SplitMix64::new(seed);
        let clock = SimClock::default();
        let network = SimNetwork::new(rng.next_u64(), clock.clone(), MAX_DELAY_MS);
        let raft_config = RaftConfig {
            seed: rng.next_u64(),
            ..RaftConfig::default()
        };
        let nodes = NODES
            .iter()
            .map(|&id| {
                let peers = NODES.iter().copied().filter(|&peer| peer != id).collect();
                Node {
                    id,
                    endpoint: network.endpoint(id),
                    raft: Raft::open(id, peers, SimDisk::default(), raft_config)
                        .expect("open on an empty SimDisk"),
                    applied: Vec::new(),
                }
            })
            .collect();
        let mut proposal_times: Vec<u64> = (0..config.proposals)
            .map(|_| rng.below(config.millis - SETTLE_MS))
            .collect();
        proposal_times.sort_unstable();
        Self {
            seed,
            millis: config.millis,
            clock,
            nodes,
            proposal_times,
            trace: Vec::new(),
            leaders: BTreeMap::new(),
            committed: Vec::new(),
            accepted: Vec::new(),
            first_leader_ms: None,
        }
    }

    pub fn run(mut self) -> Result<Report, String> {
        let mut proposals = std::mem::take(&mut self.proposal_times)
            .into_iter()
            .peekable();
        for now in 0..self.millis {
            let mut changed = false;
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
                    changed = true;
                }
            }
            while proposals.next_if_eq(&now).is_some() {
                let payload = format!("proposal-{}", self.accepted.len()).into_bytes();
                match self.current_leader() {
                    Some(i) => {
                        self.record(now, self.nodes[i].id, PROPOSE, &[&payload]);
                        self.accepted.push(payload.clone());
                        self.step(now, i, Input::Propose(payload))?;
                        changed = true;
                    }
                    None => self.record(now, 0, NO_LEADER, &[]),
                }
            }
            for i in 0..self.nodes.len() {
                changed |= self.step(now, i, Input::Tick)?;
            }
            if changed {
                self.check_safety(now)?;
            }
            self.clock.advance(1);
        }
        self.check_liveness()?;
        Ok(Report {
            trace: self.trace,
            first_leader_ms: self.first_leader_ms.expect("checked by liveness"),
        })
    }

    fn violation(&self, now: u64, message: impl std::fmt::Display) -> String {
        format!("seed {}: {message} at {now} ms", self.seed)
    }

    fn record(&mut self, now: u64, node: NodeId, kind: u8, parts: &[&[u8]]) {
        let len: usize = parts.iter().map(|part| part.len()).sum();
        self.trace.extend_from_slice(&now.to_le_bytes());
        self.trace.extend_from_slice(&node.to_le_bytes());
        self.trace.push(kind);
        self.trace.extend_from_slice(&(len as u32).to_le_bytes());
        for part in parts {
            self.trace.extend_from_slice(part);
        }
    }

    fn current_leader(&self) -> Option<usize> {
        (0..self.nodes.len())
            .filter(|&i| self.nodes[i].raft.is_leader())
            .max_by_key(|&i| self.nodes[i].raft.term())
    }

    fn step(&mut self, now: u64, i: usize, input: Input) -> Result<bool, String> {
        let outputs = self.nodes[i]
            .raft
            .step(now, input)
            .map_err(|err| self.violation(now, err))?;
        let id = self.nodes[i].id;
        let changed = !outputs.is_empty();
        for output in outputs {
            match output {
                Output::Send { to, message } => {
                    let bytes = message.encode_to_vec();
                    self.record(now, id, SEND, &[&to.to_le_bytes(), &bytes]);
                    self.nodes[i].endpoint.send(to, bytes);
                }
                Output::Apply { index, data } => {
                    self.record(now, id, APPLY, &[&index.to_le_bytes(), &data]);
                    let applied = &mut self.nodes[i].applied;
                    if index != applied.len() as u64 + 1 {
                        return Err(self.violation(
                            now,
                            format!("node {id} applied index {index} out of order"),
                        ));
                    }
                    applied.push((index, data));
                }
                Output::NotLeader { .. } => {
                    return Err(self.violation(now, format!("leader {id} answered not-leader")));
                }
            }
        }
        Ok(changed)
    }

    fn check_safety(&mut self, now: u64) -> Result<(), String> {
        for node in &self.nodes {
            if node.raft.is_leader() {
                let leader = *self.leaders.entry(node.raft.term()).or_insert(node.id);
                if leader != node.id {
                    return Err(self.violation(
                        now,
                        format!(
                            "nodes {leader} and {} both lead term {}",
                            node.id,
                            node.raft.term()
                        ),
                    ));
                }
                self.first_leader_ms.get_or_insert(now);
            }
        }
        for (a, b) in [(0, 1), (0, 2), (1, 2)] {
            let (x, y) = (
                self.nodes[a].raft.log_terms(),
                self.nodes[b].raft.log_terms(),
            );
            let shared = x.len().min(y.len());
            if let Some(last) = (0..shared).rposition(|i| x[i] == y[i])
                && x[..last] != y[..last]
            {
                return Err(self.violation(
                    now,
                    format!(
                        "logs of nodes {} and {} match at index {} but differ before it",
                        a + 1,
                        b + 1,
                        last + 1
                    ),
                ));
            }
        }
        for node in &self.nodes {
            let terms = node.raft.log_terms();
            let commit = node.raft.commit_index() as usize;
            if commit > terms.len() {
                return Err(self.violation(now, format!("node {} lost committed entries", node.id)));
            }
            for (i, &term) in terms[..commit].iter().enumerate() {
                match self.committed.get(i) {
                    Some(&committed) if committed != term => {
                        return Err(self.violation(
                            now,
                            format!("committed index {} changed term on node {}", i + 1, node.id),
                        ));
                    }
                    Some(_) => {}
                    None => self.committed.push(term),
                }
            }
        }
        let longest = self
            .nodes
            .iter()
            .map(|node| &node.applied)
            .max_by_key(|applied| applied.len())
            .expect("cluster has nodes");
        if let Some(node) = self
            .nodes
            .iter()
            .find(|node| node.applied[..] != longest[..node.applied.len()])
        {
            return Err(self.violation(
                now,
                format!("node {} applied a divergent sequence", node.id),
            ));
        }
        Ok(())
    }

    fn check_liveness(&self) -> Result<(), String> {
        let end = self.millis;
        if self.first_leader_ms.is_none() {
            return Err(self.violation(end, "no leader elected"));
        }
        for node in &self.nodes {
            let applied: BTreeSet<&[u8]> = node
                .applied
                .iter()
                .map(|(_, data)| data.as_slice())
                .collect();
            if let Some(missing) = self
                .accepted
                .iter()
                .find(|payload| !applied.contains(payload.as_slice()))
            {
                return Err(self.violation(
                    end,
                    format!(
                        "node {} never applied {}",
                        node.id,
                        String::from_utf8_lossy(missing)
                    ),
                ));
            }
        }
        Ok(())
    }
}
