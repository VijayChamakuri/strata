use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use prost::Message;
use strata_core::{Envelope, Network, NodeId};
use strata_proto::v1::peer_client::PeerClient;
use strata_proto::v1::peer_server::Peer;
use strata_proto::v1::{
    InstallSnapshot, Member, PeerAck, PeerMessage, SnapshotChunk, SnapshotHeader, SnapshotStatus,
};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{Sender, channel};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status};

use crate::cluster::Event;
use crate::metrics::Metrics;
use crate::snapshot::{SnapshotFiles, probe_message, transfer};

pub fn tcp_incoming(listener: TcpListener) -> TcpIncoming {
    TcpIncoming::from(listener).with_nodelay(Some(true))
}

const PEER_QUEUE: usize = 32;
const PEER_IN_FLIGHT: usize = 16;

struct PeerLink {
    queue: Sender<Vec<u8>>,
    client: PeerClient<Channel>,
    transfer: Option<(Instant, JoinHandle<()>)>,
}

impl Drop for PeerLink {
    fn drop(&mut self) {
        if let Some((_, task)) = &self.transfer {
            task.abort();
        }
    }
}

pub struct TcpNetwork {
    id: NodeId,
    inbound: mpsc::Receiver<Envelope>,
    addrs: BTreeMap<NodeId, String>,
    outbound: BTreeMap<NodeId, PeerLink>,
    runtime: Handle,
}

impl TcpNetwork {
    pub fn new(id: NodeId, inbound: mpsc::Receiver<Envelope>, runtime: Handle) -> Self {
        Self {
            id,
            inbound,
            addrs: BTreeMap::new(),
            outbound: BTreeMap::new(),
            runtime,
        }
    }

    pub fn learn(&mut self, members: &[Member]) {
        for member in members
            .iter()
            .filter(|m| m.id != self.id && !m.addr.is_empty())
        {
            if self.addrs.get(&member.id) != Some(&member.addr) {
                self.addrs.insert(member.id, member.addr.clone());
                self.outbound.remove(&member.id);
            }
        }
    }

    fn link(&mut self, to: NodeId) -> Option<&mut PeerLink> {
        if !self.outbound.contains_key(&to) {
            let _runtime = self.runtime.enter();
            let endpoint = Endpoint::from_shared(format!("http://{}", self.addrs.get(&to)?))
                .ok()?
                .tcp_nodelay(true)
                .connect_timeout(Duration::from_secs(1));
            let client = PeerClient::new(endpoint.connect_lazy());
            let (tx, mut rx) = channel::<Vec<u8>>(PEER_QUEUE);
            let from = self.id;
            let runtime = self.runtime.clone();
            let peer = client.clone();
            self.runtime.spawn(async move {
                let permits = Arc::new(Semaphore::new(PEER_IN_FLIGHT));
                while let Some(message) = rx.recv().await {
                    let Ok(permit) = permits.clone().acquire_owned().await else {
                        break;
                    };
                    let mut client = peer.clone();
                    runtime.spawn(async move {
                        let _permit = permit;
                        let send = client.send(PeerMessage { from, message, to });
                        let _ = tokio::time::timeout(Duration::from_secs(1), send).await;
                    });
                }
            });
            self.outbound.insert(
                to,
                PeerLink {
                    queue: tx,
                    client,
                    transfer: None,
                },
            );
        }
        self.outbound.get_mut(&to)
    }

    pub(crate) fn snapshot(
        &mut self,
        to: NodeId,
        install: InstallSnapshot,
        files: Arc<SnapshotFiles>,
        metrics: Arc<Metrics>,
        heartbeat: Duration,
    ) {
        let runtime = self.runtime.clone();
        let Some(link) = self.link(to) else { return };
        let now = Instant::now();
        if let Some((last, task)) = &mut link.transfer {
            if now.duration_since(*last) < heartbeat {
                return;
            }
            if !task.is_finished() {
                *last = now;
                if link
                    .queue
                    .try_send(probe_message(&install).encode_to_vec())
                    .is_ok()
                {
                    metrics.snapshot_heartbeats.inc();
                }
                return;
            }
        }
        let client = link.client.clone();
        link.transfer = Some((
            now,
            runtime.spawn(transfer(to, client, install, files, metrics)),
        ));
    }
}

impl Network for TcpNetwork {
    fn send(&mut self, to: NodeId, payload: Vec<u8>) {
        if let Some(link) = self.link(to) {
            let _ = link.queue.try_send(payload);
        }
    }

    fn recv(&mut self) -> Option<Envelope> {
        self.inbound.try_recv().ok()
    }
}

pub struct PeerService {
    pub id: NodeId,
    pub inbound: mpsc::Sender<Envelope>,
    pub events: mpsc::Sender<Event>,
}

#[tonic::async_trait]
impl Peer for PeerService {
    async fn send(&self, request: Request<PeerMessage>) -> Result<Response<PeerAck>, Status> {
        let message = request.into_inner();
        if message.to != 0 && message.to != self.id {
            return Ok(Response::new(PeerAck {}));
        }
        let envelope = Envelope {
            from: message.from,
            to: self.id,
            payload: message.message,
        };
        if self.inbound.send(envelope).is_err() || self.events.send(Event::Wake).is_err() {
            return Err(Status::unavailable("node stopped"));
        }
        Ok(Response::new(PeerAck {}))
    }

    async fn probe_snapshot(
        &self,
        request: Request<SnapshotHeader>,
    ) -> Result<Response<SnapshotStatus>, Status> {
        let header = self.header(request.into_inner())?;
        let (tx, rx) = oneshot::channel();
        self.events
            .send(Event::SnapshotProbe(header, tx))
            .map_err(|_| Status::unavailable("node stopped"))?;
        let needed = rx.await.map_err(|_| Status::unavailable("node stopped"))?;
        Ok(Response::new(SnapshotStatus { needed }))
    }

    async fn transfer_snapshot(
        &self,
        request: Request<tonic::Streaming<SnapshotChunk>>,
    ) -> Result<Response<PeerAck>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty snapshot stream"))?;
        let mut install = self.header(
            first
                .header
                .ok_or_else(|| Status::invalid_argument("missing snapshot header"))?,
        )?;
        let size = first.size;
        if !first.data.is_empty() {
            return Err(Status::invalid_argument(
                "unexpected data in snapshot header",
            ));
        }
        while let Some(chunk) = stream.message().await? {
            if chunk.header.is_some()
                || chunk.size != 0
                || chunk.data.is_empty()
                || install.data.len() as u64 + chunk.data.len() as u64 > size
            {
                return Err(Status::invalid_argument("invalid snapshot chunk"));
            }
            install.data.extend_from_slice(&chunk.data);
        }
        if install.data.len() as u64 != size {
            return Err(Status::data_loss("incomplete snapshot"));
        }
        self.events
            .send(Event::Install(install))
            .map_err(|_| Status::unavailable("node stopped"))?;
        Ok(Response::new(PeerAck {}))
    }
}

impl PeerService {
    fn header(&self, header: SnapshotHeader) -> Result<InstallSnapshot, Status> {
        header
            .snapshot
            .filter(|s| header.to == self.id && s.data.is_empty() && s.leader_id != 0)
            .ok_or_else(|| Status::invalid_argument("invalid snapshot header"))
    }
}
