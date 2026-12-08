use std::collections::BTreeMap;
use std::error::Error;
use std::io;
use std::iter;
use std::path::PathBuf;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message;
use strata_broker::{BrokerConfig, Machine};
use strata_core::{Clock, Disk, Network, NodeId};
use strata_proto::v1::cluster_client::ClusterClient;
use strata_proto::v1::cluster_server::{Cluster, ClusterServer};
use strata_proto::v1::command::Op;
use strata_proto::v1::node_server::NodeServer;
use strata_proto::v1::peer_server::PeerServer;
use strata_proto::v1::raft_message::Message as RaftMessageKind;
use strata_proto::v1::{
    Command, GetRequest, GetResponse, Member, MembershipRequest, MembershipResponse, Put,
    PutRequest, PutResponse, RaftMessage, StatusRequest, StatusResponse,
};
use strata_raft::{Input, Output, Raft, RaftConfig};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status};

use crate::node::NodeService;
use crate::transport::{PeerService, TcpNetwork};
use crate::{FsDisk, SystemClock};

const TICK_MS: u64 = 10;

pub enum Event {
    Wake,
    Stop,
    Put(PutRequest, oneshot::Sender<PutResponse>),
    Get(GetRequest, oneshot::Sender<GetResponse>),
    Change(Vec<Member>, oneshot::Sender<MembershipResponse>),
    Status(oneshot::Sender<StatusResponse>),
}

pub struct ClusterConfig {
    pub id: NodeId,
    pub peers: Vec<Member>,
    pub data_dir: PathBuf,
    pub raft: RaftConfig,
    pub group_commit: bool,
}

struct NodeLoop {
    id: NodeId,
    raft: Raft<FsDisk>,
    machine: Machine<FsDisk>,
    network: TcpNetwork,
    clock: SystemClock,
    snapshot_every: u64,
    applied: u64,
    opened: bool,
    snapshots_installed: u64,
    next_read: u64,
    group_commit: bool,
    proposals: Vec<(Vec<u8>, oneshot::Sender<PutResponse>)>,
    puts: BTreeMap<u64, (Vec<u8>, oneshot::Sender<PutResponse>)>,
    reads: BTreeMap<u64, (Vec<u8>, oneshot::Sender<GetResponse>)>,
    ready: Vec<(u64, Vec<u8>, oneshot::Sender<GetResponse>)>,
    change: Option<(Vec<NodeId>, oneshot::Sender<MembershipResponse>)>,
}

impl NodeLoop {
    fn run(mut self, events: mpsc::Receiver<Event>) -> io::Result<()> {
        let mut next_tick = 0;
        loop {
            if self.clock.now_ms() >= next_tick {
                self.step(Input::Tick)?;
                next_tick = self.clock.now_ms() + TICK_MS;
            }
            let wait = next_tick.saturating_sub(self.clock.now_ms());
            let first = match events.recv_timeout(Duration::from_millis(wait)) {
                Ok(event) => Some(event),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            };
            for event in first
                .into_iter()
                .chain(iter::from_fn(|| events.try_recv().ok()))
            {
                if matches!(event, Event::Stop) {
                    return Ok(());
                }
                self.handle(event)?;
            }
            self.propose()?;
            while let Some(envelope) = self.network.recv() {
                let message = RaftMessage::decode(envelope.payload.as_slice())?;
                self.step(Input::Message {
                    from: envelope.from,
                    message,
                })?;
            }
            self.settle_requests();
            if self.applied >= self.raft.snapshot_index() + self.snapshot_every {
                let data = self.machine.snapshot()?;
                self.step(Input::Snapshot {
                    index: self.applied,
                    data,
                })?;
                self.machine.compact(unix_ms())?;
            }
        }
    }

    fn hint(&self) -> u64 {
        self.raft.leader().unwrap_or(0)
    }

    fn handle(&mut self, event: Event) -> io::Result<()> {
        match event {
            Event::Wake | Event::Stop => {}
            Event::Put(request, reply) => {
                let command = Command {
                    client_id: request.client_id,
                    op_id: request.op_id,
                    op: Some(Op::Put(Put {
                        key: request.key,
                        value: request.value,
                    })),
                    now_ms: unix_ms(),
                };
                self.proposals.push((command.encode_to_vec(), reply));
                if !self.group_commit {
                    self.propose()?;
                }
            }
            Event::Get(request, reply) => {
                self.next_read += 1;
                match self.step(Input::Read(self.next_read))? {
                    Some(hint) => {
                        let _ = reply.send(GetResponse {
                            leader_hint: hint,
                            ..GetResponse::default()
                        });
                    }
                    None => {
                        self.reads.insert(self.next_read, (request.key, reply));
                    }
                }
            }
            Event::Change(voters, reply) => {
                let mut target: Vec<NodeId> = voters.iter().map(|m| m.id).collect();
                target.sort_unstable();
                match self.step(Input::ChangeMembership(voters))? {
                    Some(hint) => {
                        let _ = reply.send(MembershipResponse {
                            ok: false,
                            leader_hint: hint,
                        });
                    }
                    None => self.change = Some((target, reply)),
                }
            }
            Event::Status(reply) => {
                let (index, membership) = self.raft.committed_membership();
                let _ = reply.send(StatusResponse {
                    node_id: self.id,
                    term: self.raft.term(),
                    leader: self.raft.is_leader(),
                    commit: self.raft.commit_index(),
                    applied: self.applied,
                    snapshot_index: self.raft.snapshot_index(),
                    committed_membership: Some(membership.clone()),
                    committed_membership_index: index,
                    state: self.machine.state(),
                    snapshots_installed: self.snapshots_installed,
                });
            }
        }
        Ok(())
    }

    fn propose(&mut self) -> io::Result<()> {
        if self.proposals.is_empty() {
            return Ok(());
        }
        let (batch, replies): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.proposals).into_iter().unzip();
        if let Some(hint) = self.step(Input::Propose(batch.clone()))? {
            for reply in replies {
                let _ = reply.send(PutResponse {
                    ok: false,
                    leader_hint: hint,
                });
            }
            return Ok(());
        }
        let first = self.raft.last_index() + 1 - batch.len() as u64;
        for (index, proposal) in (first..).zip(batch.into_iter().zip(replies)) {
            self.puts.insert(index, proposal);
        }
        Ok(())
    }

    fn step(&mut self, input: Input) -> io::Result<Option<u64>> {
        let outputs = self.raft.step(self.clock.now_ms(), input)?;
        let mut refused = None;
        for output in outputs {
            match output {
                Output::Send { to, mut message } => {
                    if let Some(RaftMessageKind::InstallSnapshot(install)) = &mut message.message {
                        install.data = self.machine.ship(&install.data)?;
                    }
                    self.network.send(to, message.encode_to_vec())
                }
                Output::Apply { index, data } => {
                    self.machine.apply(index, &data)?;
                    self.applied = index;
                    if let Some((proposed, reply)) = self.puts.remove(&index)
                        && proposed == data
                    {
                        let _ = reply.send(PutResponse {
                            ok: true,
                            leader_hint: 0,
                        });
                    }
                }
                Output::Restore { index, data } => {
                    self.machine.restore(&data)?;
                    self.applied = index;
                    if self.opened {
                        self.snapshots_installed += 1;
                    }
                }
                Output::ReadReady { id, index } => {
                    if let Some((key, reply)) = self.reads.remove(&id) {
                        self.ready.push((index, key, reply));
                    }
                }
                Output::NotLeader { leader } => refused = Some(leader.unwrap_or(0)),
                Output::ChangeRefused => refused = Some(self.hint()),
            }
        }
        self.opened = true;
        self.network.learn(&self.raft.membership().voters);
        Ok(refused)
    }

    fn settle_requests(&mut self) {
        let applied = self.applied;
        for (index, key, reply) in std::mem::take(&mut self.ready) {
            if index > applied {
                self.ready.push((index, key, reply));
                continue;
            }
            let value = self.machine.kv().get(&key).cloned();
            let _ = reply.send(GetResponse {
                ok: true,
                leader_hint: 0,
                found: value.is_some(),
                value: value.unwrap_or_default(),
            });
        }
        let (_, committed) = self.raft.committed_membership();
        let mut current: Vec<NodeId> = committed.voters.iter().map(|m| m.id).collect();
        current.sort_unstable();
        if committed.old_voters.is_empty()
            && let Some((_, reply)) = self.change.take_if(|(target, _)| *target == current)
        {
            let _ = reply.send(MembershipResponse {
                ok: true,
                leader_hint: 0,
            });
        }
        if self.raft.is_leader() {
            return;
        }
        let leader_hint = self.hint();
        // An accepted put may still commit, so dropping its reply reports an unknown outcome.
        self.puts.clear();
        let reads = std::mem::take(&mut self.reads).into_values();
        for (_, reply) in reads.chain(self.ready.drain(..).map(|(_, key, reply)| (key, reply))) {
            let _ = reply.send(GetResponse {
                leader_hint,
                ..GetResponse::default()
            });
        }
        if let Some((_, reply)) = self.change.take() {
            let _ = reply.send(MembershipResponse {
                ok: false,
                leader_hint,
            });
        }
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

struct ClusterService {
    events: mpsc::Sender<Event>,
}

impl ClusterService {
    async fn ask<T>(
        &self,
        make: impl FnOnce(oneshot::Sender<T>) -> Event,
    ) -> Result<Response<T>, Status> {
        let (tx, rx) = oneshot::channel();
        self.events
            .send(make(tx))
            .map_err(|_| Status::unavailable("node stopped"))?;
        rx.await
            .map(Response::new)
            .map_err(|_| Status::unavailable("node stopped"))
    }
}

#[tonic::async_trait]
impl Cluster for ClusterService {
    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        self.ask(|tx| Event::Put(request.into_inner(), tx)).await
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        self.ask(|tx| Event::Get(request.into_inner(), tx)).await
    }

    async fn change_membership(
        &self,
        request: Request<MembershipRequest>,
    ) -> Result<Response<MembershipResponse>, Status> {
        self.ask(|tx| Event::Change(request.into_inner().voters, tx))
            .await
    }

    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        self.ask(Event::Status).await
    }
}

pub struct ClusterNode {
    events: mpsc::Sender<Event>,
    shutdown: watch::Sender<bool>,
    servers: JoinHandle<()>,
    node_loop: thread::JoinHandle<io::Result<()>>,
}

impl ClusterNode {
    pub fn start(
        config: ClusterConfig,
        client: TcpListener,
        peer: TcpListener,
    ) -> io::Result<Self> {
        let voters = if config.peers.iter().any(|m| m.id == config.id) {
            config.peers.clone()
        } else {
            Vec::new()
        };
        let disk = FsDisk::open(&config.data_dir)?;
        let broker = BrokerConfig {
            log: config.raft.log,
            ..BrokerConfig::default()
        };
        let machine = Machine::new(disk.scoped("topics")?, broker);
        let raft = Raft::open(config.id, voters, disk, config.raft)?;
        let (events_tx, events) = mpsc::channel();
        let (inbound_tx, inbound) = mpsc::channel();
        let mut network = TcpNetwork::new(config.id, inbound, tokio::runtime::Handle::current());
        network.learn(&config.peers);
        let node = NodeLoop {
            id: config.id,
            raft,
            machine,
            network,
            clock: SystemClock::default(),
            snapshot_every: config.raft.snapshot_every,
            applied: 0,
            opened: false,
            snapshots_installed: 0,
            next_read: 0,
            group_commit: config.group_commit,
            proposals: Vec::new(),
            puts: BTreeMap::new(),
            reads: BTreeMap::new(),
            ready: Vec::new(),
            change: None,
        };
        let node_loop = thread::spawn(move || node.run(events));
        let (shutdown, signal) = watch::channel(false);
        let mut client_signal = signal.clone();
        let mut peer_signal = signal;
        let client_server = Server::builder()
            .add_service(NodeServer::new(NodeService { node_id: config.id }))
            .add_service(ClusterServer::new(ClusterService {
                events: events_tx.clone(),
            }))
            .serve_with_incoming_shutdown(TcpIncoming::from(client), async move {
                let _ = client_signal.changed().await;
            });
        let peer_server = Server::builder()
            .add_service(PeerServer::new(PeerService {
                id: config.id,
                inbound: inbound_tx,
                events: events_tx.clone(),
            }))
            .serve_with_incoming_shutdown(TcpIncoming::from(peer), async move {
                let _ = peer_signal.changed().await;
            });
        let servers = tokio::spawn(async move {
            let _ = tokio::join!(client_server, peer_server);
        });
        Ok(Self {
            events: events_tx,
            shutdown,
            servers,
            node_loop,
        })
    }

    pub async fn stop(self) -> io::Result<()> {
        let _ = self.events.send(Event::Stop);
        self.wait().await
    }

    pub async fn wait(self) -> io::Result<()> {
        let node_loop = self.node_loop;
        let result = tokio::task::spawn_blocking(move || node_loop.join())
            .await
            .map_err(io::Error::other)?
            .map_err(|_| io::Error::other("node loop panicked"))?;
        let _ = self.shutdown.send(true);
        let _ = self.servers.await;
        result
    }
}

pub fn client(addr: &str) -> Result<ClusterClient<tonic::transport::Channel>, Box<dyn Error>> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
        .connect_timeout(Duration::from_millis(200))
        .timeout(Duration::from_millis(1000));
    Ok(ClusterClient::new(endpoint.connect_lazy()))
}
