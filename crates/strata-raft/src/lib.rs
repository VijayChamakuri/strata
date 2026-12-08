use std::collections::{BTreeMap, BTreeSet};
use std::io;

use prost::Message as _;
use strata_core::{Disk, NodeId, SplitMix64};
use strata_log::{Log, LogConfig};
use strata_proto::v1::raft_message::Message;
use strata_proto::v1::{
    AppendEntries, AppendEntriesResponse, Entry, InstallSnapshot, RaftMessage, RequestVote,
    RequestVoteResponse, SnapshotFile,
};

#[cfg(test)]
mod tests;

const STATE_FILE: &str = "raft-state";
const STATE_FRAME_BYTES: usize = 20;
const SNAPSHOT_PREFIX: &str = "snapshot-";

#[derive(Debug, Clone, Copy)]
pub struct RaftConfig {
    pub seed: u64,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub max_entries_per_append: usize,
    pub snapshot_every: u64,
    pub log: LogConfig,
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            seed: 0,
            heartbeat_ms: 50,
            election_min_ms: 150,
            election_max_ms: 300,
            max_entries_per_append: 64,
            snapshot_every: 1000,
            log: LogConfig::default(),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Input {
    Tick,
    Message { from: NodeId, message: RaftMessage },
    Propose(Vec<u8>),
    Snapshot { index: u64, data: Vec<u8> },
}

#[derive(Debug, PartialEq)]
pub enum Output {
    Send { to: NodeId, message: RaftMessage },
    Apply { index: u64, data: Vec<u8> },
    Restore { index: u64, data: Vec<u8> },
    NotLeader { leader: Option<NodeId> },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

pub struct Raft<D: Disk> {
    id: NodeId,
    peers: Vec<NodeId>,
    config: RaftConfig,
    log: Log<D>,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_data: Vec<u8>,
    terms: Vec<u64>,
    term: u64,
    voted_for: Option<NodeId>,
    role: Role,
    leader: Option<NodeId>,
    commit: u64,
    applied: u64,
    election_deadline: u64,
    heartbeat_due: u64,
    votes: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    rng: SplitMix64,
    outputs: Vec<Output>,
}

fn load_hard_state<D: Disk>(disk: &mut D) -> io::Result<(u64, Option<NodeId>)> {
    let len = match disk.len(STATE_FILE) {
        Ok(len) => len as usize,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((0, None)),
        Err(err) => return Err(err),
    };
    let data = disk.read_at(STATE_FILE, 0, len)?;
    let mut state = (0, None);
    let mut valid = 0;
    for frame in data.as_chunks::<STATE_FRAME_BYTES>().0 {
        if crc32c::crc32c(&frame[4..]) != u32::from_le_bytes(frame[..4].try_into().unwrap()) {
            break;
        }
        let term = u64::from_le_bytes(frame[4..12].try_into().unwrap());
        let voted_for = u64::from_le_bytes(frame[12..].try_into().unwrap());
        state = (term, Some(voted_for).filter(|&id| id != 0));
        valid += STATE_FRAME_BYTES;
    }
    if valid < data.len() {
        disk.truncate(STATE_FILE, valid as u64)?;
        disk.sync(STATE_FILE)?;
    }
    Ok(state)
}

fn snapshot_name(index: u64) -> String {
    format!("{SNAPSHOT_PREFIX}{index:020}")
}

fn load_snapshot<D: Disk>(disk: &mut D) -> io::Result<SnapshotFile> {
    let mut names: Vec<String> = disk
        .list()?
        .into_iter()
        .filter(|name| name.starts_with(SNAPSHOT_PREFIX))
        .collect();
    names.sort();
    let mut chosen = None;
    for name in names.into_iter().rev() {
        if chosen.is_none() {
            let data = disk.read_at(&name, 0, disk.len(&name)? as usize)?;
            chosen = decode_snapshot(&data);
            if chosen.is_some() {
                continue;
            }
        }
        disk.remove(&name)?;
    }
    Ok(chosen.unwrap_or_default())
}

fn decode_snapshot(data: &[u8]) -> Option<SnapshotFile> {
    let (header, payload) = data.split_at_checked(4)?;
    let crc = u32::from_le_bytes(header.try_into().ok()?);
    (crc32c::crc32c(payload) == crc)
        .then(|| SnapshotFile::decode(payload).ok())
        .flatten()
}

fn record_term(record: &[u8]) -> u64 {
    u64::from_le_bytes(record[..8].try_into().unwrap())
}

impl<D: Disk> Raft<D> {
    pub fn open(
        id: NodeId,
        peers: Vec<NodeId>,
        mut disk: D,
        config: RaftConfig,
    ) -> io::Result<Self> {
        if id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "node id 0 is reserved for no vote",
            ));
        }
        let (term, voted_for) = load_hard_state(&mut disk)?;
        let snapshot = load_snapshot(&mut disk)?;
        let mut log = Log::open(disk, config.log)?;
        let index = snapshot.index;
        let covered = log.first_offset() <= index
            && index <= log.next_offset()
            && (index == log.first_offset()
                || log.read(index - 1, 1)?.first().map(|(_, r)| record_term(r))
                    == Some(snapshot.term));
        if !covered {
            log.reset(index)?;
        }
        let terms = log
            .read(index, usize::MAX)?
            .iter()
            .map(|(_, record)| record_term(record))
            .collect();
        let outputs = if index > 0 {
            vec![Output::Restore {
                index,
                data: snapshot.data.clone(),
            }]
        } else {
            Vec::new()
        };
        Ok(Self {
            id,
            peers,
            config,
            log,
            snapshot_index: index,
            snapshot_term: snapshot.term,
            snapshot_data: snapshot.data,
            terms,
            term,
            voted_for,
            role: Role::Follower,
            leader: None,
            commit: index,
            applied: index,
            election_deadline: 0,
            heartbeat_due: 0,
            votes: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            rng: SplitMix64::new(config.seed ^ id.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            outputs,
        })
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn commit_index(&self) -> u64 {
        self.commit
    }

    pub fn log_terms(&self) -> &[u64] {
        &self.terms
    }

    pub fn snapshot_index(&self) -> u64 {
        self.snapshot_index
    }

    pub fn snapshot_term(&self) -> u64 {
        self.snapshot_term
    }

    pub fn disk_mut(&mut self) -> &mut D {
        self.log.disk_mut()
    }

    pub fn into_disk(self) -> D {
        self.log.into_disk()
    }

    pub fn step(&mut self, now: u64, input: Input) -> io::Result<Vec<Output>> {
        // A deadline of 0 means not yet armed, so a reopened node waits a full timeout.
        if self.election_deadline == 0 {
            self.reset_election_deadline(now);
        }
        match input {
            Input::Tick => self.tick(now)?,
            Input::Message { from, message } => self.receive(now, from, message)?,
            Input::Propose(data) => self.propose(data)?,
            Input::Snapshot { index, data } => self.take_snapshot(index, data)?,
        }
        self.apply()?;
        Ok(std::mem::take(&mut self.outputs))
    }

    fn last_index(&self) -> u64 {
        self.snapshot_index + self.terms.len() as u64
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        let offset = index.checked_sub(self.snapshot_index + 1)?;
        self.terms.get(offset as usize).copied()
    }

    fn last_term(&self) -> u64 {
        self.term_at(self.last_index())
            .expect("the last index is never compacted")
    }

    fn save_snapshot(&mut self, index: u64, term: u64, data: Vec<u8>) -> io::Result<()> {
        let payload = SnapshotFile {
            index,
            term,
            membership: None,
            data: data.clone(),
        }
        .encode_to_vec();
        let mut frame = crc32c::crc32c(&payload).to_le_bytes().to_vec();
        frame.extend_from_slice(&payload);
        let name = snapshot_name(index);
        let disk = self.log.disk_mut();
        disk.append(&name, &frame)?;
        disk.sync(&name)?;
        for old in disk.list()? {
            if old.starts_with(SNAPSHOT_PREFIX) && old != name {
                disk.remove(&old)?;
            }
        }
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.snapshot_data = data;
        Ok(())
    }

    fn take_snapshot(&mut self, index: u64, data: Vec<u8>) -> io::Result<()> {
        if index <= self.snapshot_index || index > self.applied {
            return Ok(());
        }
        let term = self.term_at(index).expect("applied entries are in the log");
        self.terms.drain(..(index - self.snapshot_index) as usize);
        self.save_snapshot(index, term, data)?;
        self.log.truncate_before(index)
    }

    fn persist(&mut self) -> io::Result<()> {
        let mut payload = self.term.to_le_bytes().to_vec();
        payload.extend_from_slice(&self.voted_for.unwrap_or(0).to_le_bytes());
        let mut frame = crc32c::crc32c(&payload).to_le_bytes().to_vec();
        frame.extend_from_slice(&payload);
        let disk = self.log.disk_mut();
        disk.append(STATE_FILE, &frame)?;
        disk.sync(STATE_FILE)
    }

    fn reset_election_deadline(&mut self, now: u64) {
        let spread = self.config.election_max_ms - self.config.election_min_ms + 1;
        self.election_deadline = now + self.config.election_min_ms + self.rng.below(spread);
    }

    fn send(&mut self, to: NodeId, message: Message) {
        self.outputs.push(Output::Send {
            to,
            message: RaftMessage {
                message: Some(message),
            },
        });
    }

    fn append_record(&mut self, term: u64, data: &[u8]) -> io::Result<()> {
        let mut record = term.to_le_bytes().to_vec();
        record.extend_from_slice(data);
        self.log.append(&record)?;
        self.terms.push(term);
        Ok(())
    }

    fn tick(&mut self, now: u64) -> io::Result<()> {
        if self.role == Role::Leader {
            if now >= self.heartbeat_due {
                self.broadcast_append(now)?;
            }
        } else if now >= self.election_deadline {
            self.start_election(now)?;
        }
        Ok(())
    }

    fn start_election(&mut self, now: u64) -> io::Result<()> {
        self.term += 1;
        self.role = Role::Candidate;
        self.leader = None;
        self.voted_for = Some(self.id);
        self.persist()?;
        self.votes = BTreeSet::from([self.id]);
        self.reset_election_deadline(now);
        let request = RequestVote {
            term: self.term,
            candidate_id: self.id,
            last_log_index: self.last_index(),
            last_log_term: self.last_term(),
        };
        for peer in self.peers.clone() {
            self.send(peer, Message::RequestVote(request));
        }
        Ok(())
    }

    fn become_leader(&mut self, now: u64) -> io::Result<()> {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        let next = self.last_index() + 1;
        self.next_index = self.peers.iter().map(|&peer| (peer, next)).collect();
        self.match_index = self.peers.iter().map(|&peer| (peer, 0)).collect();
        self.append_record(self.term, &[])?;
        self.broadcast_append(now)
    }

    fn broadcast_append(&mut self, now: u64) -> io::Result<()> {
        for peer in self.peers.clone() {
            self.send_append(peer)?;
        }
        self.heartbeat_due = now + self.config.heartbeat_ms;
        Ok(())
    }

    fn send_append(&mut self, peer: NodeId) -> io::Result<()> {
        let prev = self.next_index[&peer] - 1;
        let Some(prev_log_term) = self.term_at(prev) else {
            let message = InstallSnapshot {
                term: self.term,
                leader_id: self.id,
                last_index: self.snapshot_index,
                last_term: self.snapshot_term,
                membership: None,
                data: self.snapshot_data.clone(),
                read_round: 0,
            };
            self.send(peer, Message::InstallSnapshot(message));
            return Ok(());
        };
        let entries = self
            .log
            .read(prev, self.config.max_entries_per_append)?
            .into_iter()
            .map(|(_, record)| Entry {
                term: record_term(&record),
                data: record[8..].to_vec(),
                config: false,
            })
            .collect();
        let message = AppendEntries {
            term: self.term,
            leader_id: self.id,
            prev_log_index: prev,
            prev_log_term,
            entries,
            leader_commit: self.commit,
            read_round: 0,
        };
        self.send(peer, Message::AppendEntries(message));
        Ok(())
    }

    fn propose(&mut self, data: Vec<u8>) -> io::Result<()> {
        if self.role != Role::Leader {
            self.outputs.push(Output::NotLeader {
                leader: self.leader,
            });
            return Ok(());
        }
        self.append_record(self.term, &data)?;
        #[cfg(feature = "injected-commit-without-majority")]
        {
            self.commit = self.last_index();
        }
        for peer in self.peers.clone() {
            self.send_append(peer)?;
        }
        Ok(())
    }

    fn receive(&mut self, now: u64, from: NodeId, message: RaftMessage) -> io::Result<()> {
        let Some(message) = message.message else {
            return Ok(());
        };
        let term = match &message {
            Message::RequestVote(m) => m.term,
            Message::RequestVoteResponse(m) => m.term,
            Message::AppendEntries(m) => m.term,
            Message::AppendEntriesResponse(m) => m.term,
            Message::InstallSnapshot(m) => m.term,
        };
        if term > self.term {
            if self.role == Role::Leader {
                self.reset_election_deadline(now);
            }
            self.term = term;
            self.voted_for = None;
            self.role = Role::Follower;
            self.leader = None;
            self.persist()?;
        }
        match message {
            Message::RequestVote(m) => self.handle_request_vote(now, from, m),
            Message::RequestVoteResponse(m) => self.handle_vote_response(now, from, m),
            Message::AppendEntries(m) => self.handle_append(now, from, m),
            Message::AppendEntriesResponse(m) => self.handle_append_response(from, m),
            Message::InstallSnapshot(m) => self.handle_install_snapshot(now, from, m),
        }
    }

    fn handle_request_vote(&mut self, now: u64, from: NodeId, m: RequestVote) -> io::Result<()> {
        let up_to_date =
            (m.last_log_term, m.last_log_index) >= (self.last_term(), self.last_index());
        let grant = m.term == self.term
            && self.voted_for.is_none_or(|id| id == m.candidate_id)
            && up_to_date;
        if grant {
            self.voted_for = Some(m.candidate_id);
            self.persist()?;
            self.reset_election_deadline(now);
        }
        let response = RequestVoteResponse {
            term: self.term,
            vote_granted: grant,
        };
        self.send(from, Message::RequestVoteResponse(response));
        Ok(())
    }

    fn handle_vote_response(
        &mut self,
        now: u64,
        from: NodeId,
        m: RequestVoteResponse,
    ) -> io::Result<()> {
        if self.role == Role::Candidate && m.term == self.term && m.vote_granted {
            self.votes.insert(from);
            if self.votes.len() * 2 > self.peers.len() + 1 {
                self.become_leader(now)?;
            }
        }
        Ok(())
    }

    fn handle_append(&mut self, now: u64, from: NodeId, m: AppendEntries) -> io::Result<()> {
        if m.term < self.term {
            self.send_append_response(from, false, 0);
            return Ok(());
        }
        self.role = Role::Follower;
        self.leader = Some(m.leader_id);
        self.reset_election_deadline(now);
        let prev = m.prev_log_index;
        if prev >= self.snapshot_index
            && (prev > self.last_index() || self.term_at(prev) != Some(m.prev_log_term))
        {
            self.send_append_response(from, false, self.last_index().min(prev - 1));
            return Ok(());
        }
        let last_new = prev + m.entries.len() as u64;
        for (index, entry) in (prev + 1..).zip(m.entries) {
            if index <= self.snapshot_index {
                continue;
            }
            if index <= self.last_index() {
                if self.term_at(index) == Some(entry.term) {
                    continue;
                }
                self.log.truncate_after(index - 1)?;
                self.terms
                    .truncate((index - self.snapshot_index - 1) as usize);
            }
            self.append_record(entry.term, &entry.data)?;
        }
        self.commit = self.commit.max(m.leader_commit.min(last_new));
        self.send_append_response(from, true, last_new);
        Ok(())
    }

    fn handle_install_snapshot(
        &mut self,
        now: u64,
        from: NodeId,
        m: InstallSnapshot,
    ) -> io::Result<()> {
        if m.term < self.term {
            self.send_append_response(from, false, 0);
            return Ok(());
        }
        self.role = Role::Follower;
        self.leader = Some(m.leader_id);
        self.reset_election_deadline(now);
        if m.last_index > self.commit {
            if self.term_at(m.last_index) == Some(m.last_term) {
                self.terms
                    .drain(..(m.last_index - self.snapshot_index) as usize);
                self.save_snapshot(m.last_index, m.last_term, m.data.clone())?;
                self.log.truncate_before(m.last_index)?;
            } else {
                self.terms.clear();
                self.save_snapshot(m.last_index, m.last_term, m.data.clone())?;
                self.log.reset(m.last_index)?;
            }
            self.commit = m.last_index;
            self.applied = m.last_index;
            self.outputs.push(Output::Restore {
                index: m.last_index,
                data: m.data,
            });
        }
        self.send_append_response(from, true, m.last_index);
        Ok(())
    }

    fn send_append_response(&mut self, to: NodeId, success: bool, match_index: u64) {
        let response = AppendEntriesResponse {
            term: self.term,
            success,
            match_index,
            read_round: 0,
        };
        self.send(to, Message::AppendEntriesResponse(response));
    }

    fn handle_append_response(&mut self, from: NodeId, m: AppendEntriesResponse) -> io::Result<()> {
        if self.role != Role::Leader || m.term != self.term {
            return Ok(());
        }
        let matched = self.match_index[&from];
        let next = self.next_index[&from];
        if m.success {
            let matched = matched.max(m.match_index);
            self.match_index.insert(from, matched);
            self.next_index.insert(from, next.max(matched + 1));
            self.advance_commit();
            Ok(())
        } else {
            self.next_index
                .insert(from, (matched + 1).max(next.min(m.match_index + 1)));
            self.send_append(from)
        }
    }

    fn advance_commit(&mut self) {
        for index in (self.commit + 1..=self.last_index()).rev() {
            if self.term_at(index) != Some(self.term) {
                break;
            }
            let replicas = 1 + self.match_index.values().filter(|&&m| m >= index).count();
            if replicas * 2 > self.peers.len() + 1 {
                self.commit = index;
                break;
            }
        }
    }

    fn apply(&mut self) -> io::Result<()> {
        let pending = (self.commit - self.applied) as usize;
        for (offset, record) in self.log.read(self.applied, pending)? {
            self.outputs.push(Output::Apply {
                index: offset + 1,
                data: record[8..].to_vec(),
            });
        }
        self.applied = self.commit;
        Ok(())
    }
}
