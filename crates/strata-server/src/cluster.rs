use std::collections::BTreeMap;
use std::error::Error;
use std::io;
use std::iter;
use std::mem;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use opentelemetry::global::{self, BoxedSpan};
use opentelemetry::trace::{Span, TraceContextExt, Tracer};
use opentelemetry::{Context, KeyValue};
use prost::Message;
use strata_broker::{BrokerConfig, Machine};
use strata_core::{Clock, Disk, Network, NodeId};
use strata_proto::v1::broker_client::BrokerClient;
use strata_proto::v1::broker_server::{Broker, BrokerServer};
use strata_proto::v1::cluster_client::ClusterClient;
use strata_proto::v1::cluster_server::{Cluster, ClusterServer};
use strata_proto::v1::command::Op;
use strata_proto::v1::node_server::NodeServer;
use strata_proto::v1::peer_server::PeerServer;
use strata_proto::v1::raft_message::Message as RaftMessageKind;
use strata_proto::v1::{
    Command, CommitOffset, CreateTopic, Fetch, FetchOffset, GetRequest, GetResponse, Heartbeat,
    InstallSnapshot, JoinGroup, LeaveGroup, Member, MembershipRequest, MembershipResponse, Produce,
    Put, PutRequest, PutResponse, RaftMessage, Reply, StatusRequest, StatusResponse,
};
use strata_raft::{Input, Output, Raft, RaftConfig, Role};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tonic::service::interceptor::{InterceptedService, InterceptorLayer};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status};

use crate::metrics::{self, Metrics};
use crate::node::NodeService;
use crate::snapshot::{SnapshotFiles, probe_message};
use crate::transport::{PeerService, TcpNetwork, tcp_incoming};
use crate::{ClientToken, FsDisk, SystemClock};

const TICK_MS: u64 = 10;

pub enum Proposed {
    Put(oneshot::Sender<PutResponse>),
    Broker(oneshot::Sender<Reply>),
}

pub enum Query {
    Get(Vec<u8>, oneshot::Sender<GetResponse>),
    Fetch(Fetch, oneshot::Sender<Reply>),
    FetchOffset(FetchOffset, oneshot::Sender<Reply>),
}

pub enum Event {
    Wake,
    Stop,
    Propose(Command, Proposed, Context),
    Read(Query, Context),
    Change(Vec<Member>, oneshot::Sender<MembershipResponse>),
    Status(oneshot::Sender<StatusResponse>),
    SnapshotProbe(InstallSnapshot, oneshot::Sender<bool>),
    Install(InstallSnapshot),
}

fn refused(leader_hint: u64) -> Reply {
    Reply {
        leader_hint,
        ..Reply::default()
    }
}

impl Proposed {
    fn refuse(self, leader_hint: u64) {
        self.send(false, refused(leader_hint));
    }

    fn send(self, ok: bool, reply: Reply) {
        match self {
            Self::Put(tx) => {
                let leader_hint = reply.leader_hint;
                let _ = tx.send(PutResponse { ok, leader_hint });
            }
            Self::Broker(tx) => {
                let _ = tx.send(Reply { ok, ..reply });
            }
        }
    }
}

impl Query {
    fn refuse(self, leader_hint: u64) {
        match self {
            Self::Get(_, tx) => {
                let _ = tx.send(GetResponse {
                    leader_hint,
                    ..GetResponse::default()
                });
            }
            Self::Fetch(_, tx) | Self::FetchOffset(_, tx) => {
                let _ = tx.send(refused(leader_hint));
            }
        }
    }

    fn answer(self, machine: &Machine<FsDisk>) -> io::Result<()> {
        let (reply, tx) = match self {
            Self::Get(key, tx) => {
                let value = machine.kv().get(&key).cloned();
                let _ = tx.send(GetResponse {
                    ok: true,
                    leader_hint: 0,
                    found: value.is_some(),
                    value: value.unwrap_or_default(),
                });
                return Ok(());
            }
            Self::Fetch(fetch, tx) => (machine.fetch(&fetch)?, tx),
            Self::FetchOffset(fetch, tx) => (machine.fetch_offset(&fetch), tx),
        };
        let _ = tx.send(Reply { ok: true, ..reply });
        Ok(())
    }
}

pub struct ClusterConfig {
    pub id: NodeId,
    pub peers: Vec<Member>,
    pub data_dir: PathBuf,
    pub raft: RaftConfig,
    pub group_commit: bool,
}

struct PendingProposal {
    bytes: Vec<u8>,
    waiter: Proposed,
    cx: Context,
    commit_span: BoxedSpan,
}

struct NodeLoop {
    id: NodeId,
    raft: Raft<FsDisk>,
    machine: Machine<FsDisk>,
    network: TcpNetwork,
    clock: SystemClock,
    metrics: Arc<Metrics>,
    last_leader: Option<NodeId>,
    snapshot_every: u64,
    heartbeat: Duration,
    snapshot_files: Arc<SnapshotFiles>,
    applied: u64,
    opened: bool,
    snapshots_installed: u64,
    next_read: u64,
    group_commit: bool,
    proposals: Vec<(Vec<u8>, Proposed, Context)>,
    proposed: BTreeMap<u64, PendingProposal>,
    reads: BTreeMap<u64, (Query, Context, BoxedSpan)>,
    ready: Vec<(u64, Query, Context)>,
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
            self.settle_requests()?;
            if self.applied >= self.raft.snapshot_index() + self.snapshot_every {
                let data = self.machine.snapshot()?;
                self.step(Input::Snapshot {
                    index: self.applied,
                    data,
                })?;
                self.metrics.snapshots.inc();
                self.machine.compact(unix_ms())?;
                self.snapshot_files = Arc::new(SnapshotFiles::capture(&self.machine)?);
            }
        }
    }

    fn record_metrics(&mut self) {
        let leader = self.raft.leader();
        if let Some(id) = leader
            && self.last_leader != Some(id)
        {
            self.metrics.leader_changes.inc();
            self.last_leader = Some(id);
        }
        let role = match self.raft.role() {
            Role::Follower => 0,
            Role::Candidate => 1,
            Role::Leader => 2,
        };
        self.metrics.term.set(self.raft.term() as i64);
        self.metrics.role.set(role);
        self.metrics.leader_id.set(leader.unwrap_or(0) as i64);
        self.metrics
            .commit_index
            .set(self.raft.commit_index() as i64);
        self.metrics.applied_index.set(self.applied as i64);
        self.metrics.log_bytes.set(self.raft.log_bytes() as i64);
        self.metrics
            .membership_voters
            .set(self.raft.committed_membership().1.voters.len() as i64);
    }

    fn hint(&self) -> u64 {
        self.raft.leader().unwrap_or(0)
    }

    fn handle(&mut self, event: Event) -> io::Result<()> {
        match event {
            Event::Wake | Event::Stop => {}
            Event::SnapshotProbe(header, reply) => {
                self.step(Input::Message {
                    from: header.leader_id,
                    message: probe_message(&header),
                })?;
                let _ =
                    reply.send(self.raft.term() == header.term && self.applied < header.last_index);
            }
            Event::Install(snapshot) => {
                self.step(Input::Message {
                    from: snapshot.leader_id,
                    message: RaftMessage {
                        message: Some(RaftMessageKind::InstallSnapshot(snapshot)),
                    },
                })?;
            }
            Event::Propose(command, waiter, cx) => {
                let command = Command {
                    now_ms: unix_ms(),
                    ..command
                };
                self.proposals.push((command.encode_to_vec(), waiter, cx));
                if !self.group_commit {
                    self.propose()?;
                }
            }
            Event::Read(query, cx) => {
                self.next_read += 1;
                let span = global::tracer("strata").start_with_context("raft.read_index", &cx);
                match self.step(Input::Read(self.next_read))? {
                    Some(hint) => query.refuse(hint),
                    None => {
                        self.reads.insert(self.next_read, (query, cx, span));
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
                    snapshots_sent: self.metrics.snapshot_sends.get(),
                });
            }
        }
        Ok(())
    }

    fn propose(&mut self) -> io::Result<()> {
        if self.proposals.is_empty() {
            return Ok(());
        }
        let entries = mem::take(&mut self.proposals);
        self.metrics.proposals.inc_by(entries.len() as u64);
        let tracer = global::tracer("strata");
        let mut propose_spans: Vec<BoxedSpan> = entries
            .iter()
            .map(|(_, _, cx)| tracer.start_with_context("raft.propose", cx))
            .collect();
        let batch: Vec<Vec<u8>> = entries.iter().map(|(bytes, _, _)| bytes.clone()).collect();
        let refused = self.step(Input::Propose(batch))?;
        for span in &mut propose_spans {
            span.end();
        }
        if let Some(hint) = refused {
            for (_, waiter, _) in entries {
                waiter.refuse(hint);
            }
            return Ok(());
        }
        let first = self.raft.last_index() + 1 - entries.len() as u64;
        for (index, (bytes, waiter, cx)) in (first..).zip(entries) {
            let mut commit_span = tracer.start_with_context("raft.commit", &cx);
            commit_span.set_attribute(KeyValue::new("raft.index", index as i64));
            self.proposed.insert(
                index,
                PendingProposal {
                    bytes,
                    waiter,
                    cx,
                    commit_span,
                },
            );
        }
        Ok(())
    }

    fn step(&mut self, input: Input) -> io::Result<Option<u64>> {
        let outputs = self.raft.step(self.clock.now_ms(), input)?;
        let mut refused = None;
        let tracer = global::tracer("strata");
        for output in outputs {
            match output {
                Output::Send { to, message } => {
                    if let Some(RaftMessageKind::InstallSnapshot(install)) = message.message {
                        self.network.snapshot(
                            to,
                            install,
                            self.snapshot_files.clone(),
                            self.metrics.clone(),
                            self.heartbeat,
                        );
                    } else {
                        self.network.send(to, message.encode_to_vec());
                    }
                }
                Output::Apply { index, data } => {
                    let pending = self.proposed.remove(&index);
                    let mut apply_span = pending
                        .as_ref()
                        .filter(|p| p.bytes == data)
                        .map(|p| tracer.start_with_context("raft.apply", &p.cx));
                    let reply = self.machine.apply(index, &data)?;
                    if let Some(span) = &mut apply_span {
                        span.end();
                    }
                    self.applied = index;
                    if let Some(mut pending) = pending
                        && pending.bytes == data
                    {
                        pending.commit_span.end();
                        pending.waiter.send(true, reply);
                    }
                }
                Output::Restore { index, data } => {
                    self.machine.restore(&data)?;
                    self.snapshot_files = Arc::new(SnapshotFiles::capture(&self.machine)?);
                    self.applied = index;
                    if self.opened {
                        self.snapshots_installed += 1;
                        self.metrics.snapshots.inc();
                    }
                }
                Output::ReadReady { id, index } => {
                    if let Some((query, cx, mut span)) = self.reads.remove(&id) {
                        span.end();
                        self.ready.push((index, query, cx));
                    }
                }
                Output::NotLeader { leader } => refused = Some(leader.unwrap_or(0)),
                Output::ChangeRefused => refused = Some(self.hint()),
            }
        }
        self.opened = true;
        self.network.learn(&self.raft.membership().voters);
        self.record_metrics();
        Ok(refused)
    }

    fn settle_requests(&mut self) -> io::Result<()> {
        let applied = self.applied;
        let (ready, waiting) = mem::take(&mut self.ready)
            .into_iter()
            .partition::<Vec<_>, _>(|(index, _, _)| *index <= applied);
        self.ready = waiting;
        let tracer = global::tracer("strata");
        for (_, query, cx) in ready {
            let mut span = tracer.start_with_context("raft.apply", &cx);
            query.answer(&self.machine)?;
            span.end();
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
            return Ok(());
        }
        let leader_hint = self.hint();
        // An accepted proposal may still commit, so dropping its reply reports an unknown outcome.
        self.proposed.clear();
        let reads = mem::take(&mut self.reads)
            .into_values()
            .map(|(query, _, _)| query);
        for query in reads.chain(self.ready.drain(..).map(|(_, query, _)| query)) {
            query.refuse(leader_hint);
        }
        if let Some((_, reply)) = self.change.take() {
            let _ = reply.send(MembershipResponse {
                ok: false,
                leader_hint,
            });
        }
        Ok(())
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

#[derive(Clone)]
struct ClientApi {
    events: mpsc::Sender<Event>,
    metrics: Arc<Metrics>,
}

impl ClientApi {
    async fn propose(&self, rpc: &'static str, op: Op) -> Result<Response<Reply>, Status> {
        let command = Command {
            client_id: 0,
            op_id: 0,
            op: Some(op),
            now_ms: 0,
        };
        self.ask(rpc, |cx, tx| {
            Event::Propose(command, Proposed::Broker(tx), cx)
        })
        .await
    }

    async fn ask<T>(
        &self,
        rpc: &'static str,
        make: impl FnOnce(Context, oneshot::Sender<T>) -> Event,
    ) -> Result<Response<T>, Status> {
        let start = Instant::now();
        let span = global::tracer("strata").start(rpc);
        let cx = Context::current_with_span(span);
        let (tx, rx) = oneshot::channel();
        let result = match self.events.send(make(cx.clone(), tx)) {
            Ok(()) => rx
                .await
                .map(Response::new)
                .map_err(|_| Status::unavailable("node stopped")),
            Err(_) => Err(Status::unavailable("node stopped")),
        };
        cx.span().end();
        self.metrics.observe_rpc(rpc, start.elapsed().as_secs_f64());
        result
    }
}

#[tonic::async_trait]
impl Cluster for ClientApi {
    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        let request = request.into_inner();
        let command = Command {
            client_id: request.client_id,
            op_id: request.op_id,
            op: Some(Op::Put(Put {
                key: request.key,
                value: request.value,
            })),
            now_ms: 0,
        };
        self.ask("put", |cx, tx| {
            Event::Propose(command, Proposed::Put(tx), cx)
        })
        .await
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let key = request.into_inner().key;
        self.ask("get", |cx, tx| Event::Read(Query::Get(key, tx), cx))
            .await
    }

    async fn change_membership(
        &self,
        request: Request<MembershipRequest>,
    ) -> Result<Response<MembershipResponse>, Status> {
        let voters = request.into_inner().voters;
        self.ask("change_membership", |_, tx| Event::Change(voters, tx))
            .await
    }

    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        self.ask("status", |_, tx| Event::Status(tx)).await
    }
}

#[tonic::async_trait]
impl Broker for ClientApi {
    async fn create_topic(&self, request: Request<CreateTopic>) -> Result<Response<Reply>, Status> {
        self.propose("create_topic", Op::CreateTopic(request.into_inner()))
            .await
    }

    async fn produce(&self, request: Request<Produce>) -> Result<Response<Reply>, Status> {
        self.propose("produce", Op::Produce(request.into_inner()))
            .await
    }

    async fn fetch(&self, request: Request<Fetch>) -> Result<Response<Reply>, Status> {
        let fetch = request.into_inner();
        self.ask("fetch", |cx, tx| Event::Read(Query::Fetch(fetch, tx), cx))
            .await
    }

    async fn join_group(&self, request: Request<JoinGroup>) -> Result<Response<Reply>, Status> {
        self.propose("join_group", Op::JoinGroup(request.into_inner()))
            .await
    }

    async fn heartbeat(&self, request: Request<Heartbeat>) -> Result<Response<Reply>, Status> {
        self.propose("heartbeat", Op::Heartbeat(request.into_inner()))
            .await
    }

    async fn leave_group(&self, request: Request<LeaveGroup>) -> Result<Response<Reply>, Status> {
        self.propose("leave_group", Op::LeaveGroup(request.into_inner()))
            .await
    }

    async fn commit_offset(
        &self,
        request: Request<CommitOffset>,
    ) -> Result<Response<Reply>, Status> {
        self.propose("commit_offset", Op::CommitOffset(request.into_inner()))
            .await
    }

    async fn fetch_offset(&self, request: Request<FetchOffset>) -> Result<Response<Reply>, Status> {
        let fetch = request.into_inner();
        self.ask("fetch_offset", |cx, tx| {
            Event::Read(Query::FetchOffset(fetch, tx), cx)
        })
        .await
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
        metrics_listener: Option<TcpListener>,
    ) -> io::Result<Self> {
        Self::start_with_client_token(
            config,
            client,
            peer,
            metrics_listener,
            ClientToken::default(),
        )
    }

    pub fn start_with_client_token(
        config: ClusterConfig,
        client: TcpListener,
        peer: TcpListener,
        metrics_listener: Option<TcpListener>,
        token: ClientToken,
    ) -> io::Result<Self> {
        let voters = if config.peers.iter().any(|m| m.id == config.id) {
            config.peers.clone()
        } else {
            Vec::new()
        };
        let metrics = Arc::new(Metrics::new());
        let disk = FsDisk::open_with_metrics(&config.data_dir, metrics.fsync_duration.clone())?;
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
            metrics: metrics.clone(),
            last_leader: None,
            snapshot_every: config.raft.snapshot_every,
            heartbeat: Duration::from_millis(config.raft.heartbeat_ms),
            snapshot_files: Arc::default(),
            applied: 0,
            opened: false,
            snapshots_installed: 0,
            next_read: 0,
            group_commit: config.group_commit,
            proposals: Vec::new(),
            proposed: BTreeMap::new(),
            reads: BTreeMap::new(),
            ready: Vec::new(),
            change: None,
        };
        let node_loop = thread::spawn(move || node.run(events));
        let (shutdown, signal) = watch::channel(false);
        let mut client_signal = signal.clone();
        let mut peer_signal = signal.clone();
        let metrics_signal = signal;
        let api = ClientApi {
            events: events_tx.clone(),
            metrics: metrics.clone(),
        };
        let client_server = Server::builder()
            .layer(InterceptorLayer::new(move |request| {
                token.authorize(request)
            }))
            .add_service(NodeServer::new(NodeService { node_id: config.id }))
            .add_service(ClusterServer::new(api.clone()))
            .add_service(BrokerServer::new(api))
            .serve_with_incoming_shutdown(tcp_incoming(client), async move {
                let _ = client_signal.changed().await;
            });
        let peer_server = Server::builder()
            .add_service(PeerServer::new(PeerService {
                id: config.id,
                inbound: inbound_tx,
                events: events_tx.clone(),
            }))
            .serve_with_incoming_shutdown(tcp_incoming(peer), async move {
                let _ = peer_signal.changed().await;
            });
        let metrics_server = async move {
            if let Some(listener) = metrics_listener {
                metrics::serve(listener, metrics, metrics_signal).await;
            }
        };
        let servers = tokio::spawn(async move {
            let _ = tokio::join!(client_server, peer_server, metrics_server);
        });
        Ok(Self {
            events: events_tx,
            shutdown,
            servers,
            node_loop,
        })
    }

    pub fn stopper(&self) -> impl FnOnce() + Send + 'static {
        let events = self.events.clone();
        move || {
            let _ = events.send(Event::Stop);
        }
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

fn channel(addr: &str) -> Result<Channel, Box<dyn Error>> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))?
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_millis(200))
        .timeout(Duration::from_millis(1000));
    Ok(endpoint.connect_lazy())
}

pub fn client(addr: &str) -> Result<ClusterClient<Channel>, Box<dyn Error>> {
    Ok(ClusterClient::new(channel(addr)?))
}

pub fn broker_client(addr: &str) -> Result<BrokerClient<Channel>, Box<dyn Error>> {
    Ok(BrokerClient::new(channel(addr)?))
}

pub fn client_from_env(
    addr: &str,
) -> Result<ClusterClient<InterceptedService<Channel, ClientToken>>, Box<dyn Error>> {
    Ok(ClusterClient::with_interceptor(
        channel(addr)?,
        ClientToken::from_env()?,
    ))
}

pub fn broker_client_from_env(
    addr: &str,
) -> Result<BrokerClient<InterceptedService<Channel, ClientToken>>, Box<dyn Error>> {
    Ok(BrokerClient::with_interceptor(
        channel(addr)?,
        ClientToken::from_env()?,
    ))
}
