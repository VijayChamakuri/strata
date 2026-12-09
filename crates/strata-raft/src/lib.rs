#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use prost::Message as _;
use strata_core::{Disk, NodeId, SplitMix64};
use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_proto::v1::raft_message::Message;
use strata_proto::v1::{
    AppendEntries, AppendEntriesResponse, Entry, InstallSnapshot, Member, Membership, RaftMessage,
    RequestVote, RequestVoteResponse, SnapshotFile,
};

#[cfg(test)]
mod tests;

const STATE_FILE: &str = "raft-state";
const STATE_FRAME_BYTES: usize = 20;
const SNAPSHOT_PREFIX: &str = "snapshot-";
const RECORD_HEADER: usize = 9;

pub const INJECTED: &[&str] = &[
    #[cfg(feature = "injected-commit-without-majority")]
    "injected-commit-without-majority",
    #[cfg(feature = "injected-read-without-quorum")]
    "injected-read-without-quorum",
];

#[derive(Debug, Clone, Copy)]
pub struct RaftConfig {
    pub seed: u64,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub max_entries_per_append: usize,
    pub snapshot_every: u64,
    pub catch_up_entries: u64,
    pub max_pinned_entries: u64,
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
            catch_up_entries: 5000,
            max_pinned_entries: 1_000_000,
            log: LogConfig::default(),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Input {
    Tick,
    Message { from: NodeId, message: RaftMessage },
    Propose(Vec<Vec<u8>>),
    Snapshot { index: u64, data: Vec<u8> },
    ChangeMembership(Vec<Member>),
    Read(u64),
}

#[derive(Debug, PartialEq)]
pub enum Output {
    Send { to: NodeId, message: RaftMessage },
    Apply { index: u64, data: Vec<u8> },
    Restore { index: u64, data: Vec<u8> },
    NotLeader { leader: Option<NodeId> },
    ChangeRefused,
    ReadReady { id: u64, index: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

pub struct Raft<D: Disk> {
    id: NodeId,
    config: RaftConfig,
    log: Log<D>,
    snapshot_index: u64,
    snapshot_term: u64,
    snapshot_data: Vec<u8>,
    terms: Vec<u64>,
    configs: Vec<(u64, Membership)>,
    term: u64,
    voted_for: Option<NodeId>,
    role: Role,
    leader: Option<NodeId>,
    leader_seen_at: Option<u64>,
    commit: u64,
    applied: u64,
    election_deadline: u64,
    heartbeat_due: u64,
    votes: BTreeSet<NodeId>,
    next_index: BTreeMap<NodeId, u64>,
    match_index: BTreeMap<NodeId, u64>,
    waiting_reads: Vec<u64>,
    reads: Vec<(u64, u64, u64)>,
    read_round: u64,
    acked_round: BTreeMap<NodeId, u64>,
    pins: BTreeMap<NodeId, u64>,
    heard_at: BTreeMap<NodeId, u64>,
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

fn load_snapshot<D: Disk>(disk: &mut D) -> io::Result<Option<SnapshotFile>> {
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
    Ok(chosen)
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

fn record_entry(record: &[u8]) -> Entry {
    Entry {
        term: record_term(record),
        data: record[RECORD_HEADER..].to_vec(),
        config: record[8] == 1,
    }
}

fn members(membership: &Membership) -> impl Iterator<Item = NodeId> + '_ {
    membership
        .voters
        .iter()
        .chain(&membership.old_voters)
        .map(|member| member.id)
}

fn quorum(membership: &Membership, has: impl Fn(NodeId) -> bool) -> bool {
    let majority =
        |group: &[Member]| group.iter().filter(|member| has(member.id)).count() * 2 > group.len();
    majority(&membership.voters)
        && (membership.old_voters.is_empty() || majority(&membership.old_voters))
}

impl<D: Disk> Raft<D> {
    pub fn open(
        id: NodeId,
        voters: Vec<Member>,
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
        let unsynced = LogConfig {
            fsync: FsyncPolicy::Never,
            ..config.log
        };
        let mut log = Log::open(disk, unsynced)?;
        let (index, snapshot_term) = snapshot.as_ref().map_or((0, 0), |s| (s.index, s.term));
        let covered = log.first_offset() <= index
            && index <= log.next_offset()
            && (index == log.first_offset()
                || log.read(index - 1, 1)?.first().map(|(_, r)| record_term(r))
                    == Some(snapshot_term));
        if !covered {
            log.reset(index)?;
        }
        let base = snapshot.as_ref().map_or(
            Membership {
                voters,
                old_voters: Vec::new(),
            },
            |s| s.membership.clone().unwrap_or_default(),
        );
        let mut configs = vec![(index, base)];
        let mut terms = Vec::new();
        for (offset, record) in log.read(index, usize::MAX)? {
            if offset != index + terms.len() as u64 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("raft log has a gap before offset {offset}"),
                ));
            }
            let entry = record_entry(&record);
            if entry.config {
                configs.push((offset + 1, Membership::decode(entry.data.as_slice())?));
            }
            terms.push(entry.term);
        }
        let outputs = snapshot
            .as_ref()
            .map(|s| Output::Restore {
                index,
                data: s.data.clone(),
            })
            .into_iter()
            .collect();
        Ok(Self {
            id,
            config,
            log,
            snapshot_index: index,
            snapshot_term,
            snapshot_data: snapshot.map(|s| s.data).unwrap_or_default(),
            terms,
            configs,
            term,
            voted_for,
            role: Role::Follower,
            leader: None,
            leader_seen_at: None,
            commit: index,
            applied: index,
            election_deadline: 0,
            heartbeat_due: 0,
            votes: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            waiting_reads: Vec::new(),
            reads: Vec::new(),
            read_round: 0,
            acked_round: BTreeMap::new(),
            pins: BTreeMap::new(),
            heard_at: BTreeMap::new(),
            rng: SplitMix64::new(config.seed ^ id.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            outputs,
        })
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn log_bytes(&self) -> u64 {
        self.log.bytes()
    }

    pub fn commit_index(&self) -> u64 {
        self.commit
    }

    pub fn last_index(&self) -> u64 {
        self.snapshot_index + self.terms.len() as u64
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

    pub fn membership(&self) -> &Membership {
        &self
            .configs
            .last()
            .expect("there is always a base config")
            .1
    }

    pub fn committed_membership(&self) -> (u64, &Membership) {
        self.config_at(self.commit)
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
            Input::Propose(batch) => self.propose(batch)?,
            Input::Snapshot { index, data } => self.take_snapshot(now, index, data)?,
            Input::ChangeMembership(voters) => self.change_membership(voters)?,
            Input::Read(id) => self.read(id)?,
        }
        self.apply()?;
        if self.config.log.fsync == FsyncPolicy::Always {
            self.log.sync()?;
        }
        Ok(std::mem::take(&mut self.outputs))
    }

    fn config_at(&self, index: u64) -> (u64, &Membership) {
        let (at, membership) = self
            .configs
            .iter()
            .rev()
            .find(|(at, _)| *at <= index)
            .expect("the base config is at or below every index");
        (*at, membership)
    }

    fn peers(&self) -> Vec<NodeId> {
        let ids: BTreeSet<NodeId> = members(self.membership()).collect();
        ids.into_iter().filter(|&id| id != self.id).collect()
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

    fn persist(&mut self) -> io::Result<()> {
        let mut payload = self.term.to_le_bytes().to_vec();
        payload.extend_from_slice(&self.voted_for.unwrap_or(0).to_le_bytes());
        let mut frame = crc32c::crc32c(&payload).to_le_bytes().to_vec();
        frame.extend_from_slice(&payload);
        let disk = self.log.disk_mut();
        disk.append(STATE_FILE, &frame)?;
        disk.sync(STATE_FILE)
    }

    fn save_snapshot(
        &mut self,
        index: u64,
        term: u64,
        membership: Membership,
        data: Vec<u8>,
    ) -> io::Result<()> {
        let payload = SnapshotFile {
            index,
            term,
            membership: Some(membership.clone()),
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
        self.configs.retain(|(at, _)| *at > index);
        self.configs.insert(0, (index, membership));
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.snapshot_data = data;
        Ok(())
    }

    fn take_snapshot(&mut self, now: u64, index: u64, data: Vec<u8>) -> io::Result<()> {
        if index <= self.snapshot_index || index > self.applied {
            return Ok(());
        }
        let term = self.term_at(index).expect("applied entries are in the log");
        let membership = self.config_at(index).1.clone();
        self.terms.drain(..(index - self.snapshot_index) as usize);
        self.save_snapshot(index, term, membership, data)?;
        let heard_since = now.saturating_sub(10 * self.config.election_max_ms);
        self.pins.retain(|peer, pinned| {
            let installed = self.match_index.get(peer).is_some_and(|&m| m >= *pinned);
            (!installed || self.heard_at.get(peer).is_some_and(|&at| at >= heard_since))
                && index - *pinned <= self.config.max_pinned_entries
        });
        self.log
            .truncate_before(self.retained_from().saturating_sub(1))
    }

    fn retained_from(&self) -> u64 {
        self.pins.values().fold(
            self.snapshot_index
                .saturating_sub(self.config.catch_up_entries),
            |from, &pinned| from.min(pinned),
        )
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

    fn append_record(&mut self, entry: &Entry) -> io::Result<()> {
        let mut record = entry.term.to_le_bytes().to_vec();
        record.push(u8::from(entry.config));
        record.extend_from_slice(&entry.data);
        self.log.append(&record)?;
        self.terms.push(entry.term);
        if entry.config {
            let membership = Membership::decode(entry.data.as_slice())?;
            self.configs.push((self.last_index(), membership));
            if self.role == Role::Leader {
                let next = self.last_index();
                for peer in self.peers() {
                    self.next_index.entry(peer).or_insert(next);
                    self.match_index.entry(peer).or_insert(0);
                }
            }
        }
        Ok(())
    }

    fn append_own(&mut self, data: Vec<u8>, config: bool) -> io::Result<()> {
        let entry = Entry {
            term: self.term,
            data,
            config,
        };
        self.append_record(&entry)
    }

    fn tick(&mut self, now: u64) -> io::Result<()> {
        if self.role == Role::Leader {
            if now >= self.heartbeat_due {
                self.broadcast_append(now)?;
            }
        } else if now >= self.election_deadline {
            if members(self.membership()).any(|id| id == self.id) {
                self.start_election(now)?;
            } else {
                self.reset_election_deadline(now);
            }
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
        for peer in self.peers() {
            self.send(peer, Message::RequestVote(request));
        }
        Ok(())
    }

    fn become_leader(&mut self, now: u64) -> io::Result<()> {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        let next = self.last_index() + 1;
        self.next_index = self.peers().into_iter().map(|peer| (peer, next)).collect();
        self.match_index = self.peers().into_iter().map(|peer| (peer, 0)).collect();
        self.acked_round.clear();
        self.waiting_reads.clear();
        self.reads.clear();
        // The bootstrap config is implicit until the first leader writes it, so joining nodes learn it.
        if self.configs.len() == 1 && self.configs[0].0 == 0 {
            let bootstrap = self.configs[0].1.encode_to_vec();
            self.append_own(bootstrap, true)?;
        } else {
            self.append_own(Vec::new(), false)?;
        }
        self.broadcast_append(now)
    }

    fn broadcast_append(&mut self, now: u64) -> io::Result<()> {
        for peer in self.peers() {
            self.send_append(peer)?;
        }
        self.heartbeat_due = now + self.config.heartbeat_ms;
        Ok(())
    }

    fn send_append(&mut self, peer: NodeId) -> io::Result<()> {
        let prev = self.next_index[&peer] - 1;
        let mut prev_term = self.term_at(prev);
        if prev_term.is_none()
            && prev > 0
            && prev < self.snapshot_index
            && prev >= self.retained_from()
        {
            prev_term = self
                .log
                .read(prev - 1, 1)?
                .first()
                .filter(|(offset, _)| *offset == prev - 1)
                .map(|(_, entry)| record_term(entry));
        }
        let Some(prev_log_term) = prev_term else {
            self.pins.entry(peer).or_insert(self.snapshot_index);
            let message = InstallSnapshot {
                term: self.term,
                leader_id: self.id,
                last_index: self.snapshot_index,
                last_term: self.snapshot_term,
                membership: Some(self.configs[0].1.clone()),
                data: self.snapshot_data.clone(),
                read_round: self.read_round,
            };
            self.send(peer, Message::InstallSnapshot(message));
            return Ok(());
        };
        let entries = self
            .log
            .read(prev, self.config.max_entries_per_append)?
            .iter()
            .map(|(_, record)| record_entry(record))
            .collect();
        let message = AppendEntries {
            term: self.term,
            leader_id: self.id,
            prev_log_index: prev,
            prev_log_term,
            entries,
            leader_commit: self.commit,
            read_round: self.read_round,
        };
        self.send(peer, Message::AppendEntries(message));
        Ok(())
    }

    fn not_leader(&mut self) -> bool {
        if self.role != Role::Leader {
            self.outputs.push(Output::NotLeader {
                leader: self.leader,
            });
        }
        self.role != Role::Leader
    }

    fn propose(&mut self, batch: Vec<Vec<u8>>) -> io::Result<()> {
        if self.not_leader() {
            return Ok(());
        }
        for data in batch {
            self.append_own(data, false)?;
        }
        #[cfg(feature = "injected-commit-without-majority")]
        {
            self.commit = self.last_index();
        }
        for peer in self.peers() {
            self.send_append(peer)?;
        }
        Ok(())
    }

    fn read(&mut self, id: u64) -> io::Result<()> {
        if self.not_leader() {
            return Ok(());
        }
        if self.term_at(self.commit) == Some(self.term) {
            self.start_read(id)
        } else {
            self.waiting_reads.push(id);
            Ok(())
        }
    }

    fn start_read(&mut self, id: u64) -> io::Result<()> {
        if cfg!(feature = "injected-read-without-quorum") {
            self.outputs.push(Output::ReadReady {
                id,
                index: self.commit,
            });
            return Ok(());
        }
        self.read_round += 1;
        self.reads.push((id, self.commit, self.read_round));
        for peer in self.peers() {
            self.send_append(peer)?;
        }
        self.confirm_reads();
        Ok(())
    }

    fn confirm_reads(&mut self) {
        while let Some(&(id, index, round)) = self.reads.first() {
            let acked =
                |peer| peer == self.id || self.acked_round.get(&peer).is_some_and(|&r| r >= round);
            if !quorum(self.membership(), acked) {
                break;
            }
            self.reads.remove(0);
            self.outputs.push(Output::ReadReady { id, index });
        }
    }

    fn change_membership(&mut self, voters: Vec<Member>) -> io::Result<()> {
        if self.not_leader() {
            return Ok(());
        }
        let (latest, current) = self.configs.last().expect("there is always a base config");
        if !current.old_voters.is_empty() || *latest > self.commit {
            self.outputs.push(Output::ChangeRefused);
            return Ok(());
        }
        let joint = Membership {
            voters,
            old_voters: current.voters.clone(),
        };
        self.append_own(joint.encode_to_vec(), true)?;
        for peer in self.peers() {
            self.send_append(peer)?;
        }
        Ok(())
    }

    fn receive(&mut self, now: u64, from: NodeId, message: RaftMessage) -> io::Result<()> {
        let Some(message) = message.message else {
            return Ok(());
        };
        self.heard_at.insert(from, now);
        let term = match &message {
            Message::RequestVote(m) => m.term,
            Message::RequestVoteResponse(m) => m.term,
            Message::AppendEntries(m) => m.term,
            Message::AppendEntriesResponse(m) => m.term,
            Message::InstallSnapshot(m) => m.term,
        };
        let leader_alive = self.role == Role::Leader
            || self
                .leader_seen_at
                .is_some_and(|seen| now < seen + self.config.election_min_ms);
        if matches!(message, Message::RequestVote(_)) && term > self.term && leader_alive {
            return Ok(());
        }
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
            if quorum(self.membership(), |id| self.votes.contains(&id)) {
                self.become_leader(now)?;
            }
        }
        Ok(())
    }

    fn follow(&mut self, now: u64, leader: NodeId) {
        self.role = Role::Follower;
        self.leader = Some(leader);
        self.pins.clear();
        self.leader_seen_at = Some(now);
        self.reset_election_deadline(now);
    }

    fn handle_append(&mut self, now: u64, from: NodeId, m: AppendEntries) -> io::Result<()> {
        if m.term < self.term {
            self.send_append_response(from, false, 0, 0);
            return Ok(());
        }
        self.follow(now, m.leader_id);
        let prev = m.prev_log_index;
        if prev >= self.snapshot_index
            && (prev > self.last_index() || self.term_at(prev) != Some(m.prev_log_term))
        {
            let hint = self.last_index().min(prev.saturating_sub(1));
            self.send_append_response(from, false, hint, m.read_round);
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
                self.configs.retain(|(at, _)| *at < index);
            }
            self.append_record(&entry)?;
        }
        self.commit = self.commit.max(m.leader_commit.min(last_new));
        self.send_append_response(from, true, last_new, m.read_round);
        Ok(())
    }

    fn handle_install_snapshot(
        &mut self,
        now: u64,
        from: NodeId,
        m: InstallSnapshot,
    ) -> io::Result<()> {
        if m.term < self.term {
            self.send_append_response(from, false, 0, 0);
            return Ok(());
        }
        self.follow(now, m.leader_id);
        if m.last_index > self.commit {
            let membership = m.membership.unwrap_or_default();
            if self.term_at(m.last_index) == Some(m.last_term) {
                self.terms
                    .drain(..(m.last_index - self.snapshot_index) as usize);
                self.save_snapshot(m.last_index, m.last_term, membership, m.data.clone())?;
                self.log.truncate_before(m.last_index)?;
            } else {
                self.terms.clear();
                self.configs.clear();
                self.save_snapshot(m.last_index, m.last_term, membership, m.data.clone())?;
                self.log.reset(m.last_index)?;
            }
            self.commit = m.last_index;
            self.applied = m.last_index;
            self.outputs.push(Output::Restore {
                index: m.last_index,
                data: m.data,
            });
        }
        self.send_append_response(from, true, m.last_index, m.read_round);
        Ok(())
    }

    fn send_append_response(
        &mut self,
        to: NodeId,
        success: bool,
        match_index: u64,
        read_round: u64,
    ) {
        let response = AppendEntriesResponse {
            term: self.term,
            success,
            match_index,
            read_round,
        };
        self.send(to, Message::AppendEntriesResponse(response));
    }

    fn handle_append_response(&mut self, from: NodeId, m: AppendEntriesResponse) -> io::Result<()> {
        if self.role != Role::Leader || m.term != self.term {
            return Ok(());
        }
        let acked = self.acked_round.entry(from).or_insert(0);
        *acked = (*acked).max(m.read_round);
        self.confirm_reads();
        let (Some(&matched), Some(&next)) =
            (self.match_index.get(&from), self.next_index.get(&from))
        else {
            return Ok(());
        };
        if m.success {
            let matched = matched.max(m.match_index);
            self.match_index.insert(from, matched);
            self.next_index.insert(from, next.max(matched + 1));
            self.advance_commit()?;
            if matched >= self.commit {
                self.pins.remove(&from);
            }
            Ok(())
        } else {
            self.next_index
                .insert(from, (matched + 1).max(next.min(m.match_index + 1)));
            self.send_append(from)
        }
    }

    fn advance_commit(&mut self) -> io::Result<()> {
        for index in (self.commit + 1..=self.last_index()).rev() {
            if self.term_at(index) != Some(self.term) {
                break;
            }
            let replicated =
                |id| id == self.id || self.match_index.get(&id).is_some_and(|&m| m >= index);
            if quorum(self.membership(), replicated) {
                self.commit = index;
                break;
            }
        }
        if self.term_at(self.commit) == Some(self.term) {
            for id in std::mem::take(&mut self.waiting_reads) {
                self.start_read(id)?;
            }
        }
        let (latest, current) = self.configs.last().expect("there is always a base config");
        if *latest > self.commit {
            return Ok(());
        }
        if !current.old_voters.is_empty() {
            let new = Membership {
                voters: current.voters.clone(),
                old_voters: Vec::new(),
            };
            self.append_own(new.encode_to_vec(), true)?;
            for peer in self.peers() {
                self.send_append(peer)?;
            }
        } else if !members(current).any(|id| id == self.id) {
            self.role = Role::Follower;
            self.leader = None;
        }
        Ok(())
    }

    fn apply(&mut self) -> io::Result<()> {
        let pending = (self.commit - self.applied) as usize;
        for (offset, record) in self.log.read(self.applied, pending)? {
            let entry = record_entry(&record);
            self.outputs.push(Output::Apply {
                index: offset + 1,
                data: if entry.config { Vec::new() } else { entry.data },
            });
        }
        self.applied = self.commit;
        Ok(())
    }
}
