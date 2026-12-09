use std::collections::BTreeMap;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use prometheus_client::metrics::counter::Counter;
use strata_core::{Envelope, Network, NodeId};
use strata_proto::v1::peer_client::PeerClient;
use strata_proto::v1::peer_server::Peer;
use strata_proto::v1::{Member, PeerAck, PeerMessage};
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::{Sender, channel};
use tonic::transport::Endpoint;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use crate::cluster::Event;

pub fn tcp_incoming(listener: TcpListener) -> TcpIncoming {
    TcpIncoming::from(listener).with_nodelay(Some(true))
}

const PEER_QUEUE: usize = 32;
const PEER_IN_FLIGHT: usize = 16;

struct Outbound {
    payload: Vec<u8>,
    snapshot_sends: Option<Counter>,
}

pub struct TcpNetwork {
    id: NodeId,
    inbound: mpsc::Receiver<Envelope>,
    addrs: BTreeMap<NodeId, String>,
    outbound: BTreeMap<NodeId, Sender<Outbound>>,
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

    fn sender(&mut self, to: NodeId) -> Option<&Sender<Outbound>> {
        if !self.outbound.contains_key(&to) {
            let _runtime = self.runtime.enter();
            let endpoint = Endpoint::from_shared(format!("http://{}", self.addrs.get(&to)?))
                .ok()?
                .tcp_nodelay(true)
                .connect_timeout(Duration::from_millis(1000))
                .timeout(Duration::from_millis(1000));
            let client = PeerClient::new(endpoint.connect_lazy());
            let (tx, mut rx) = channel::<Outbound>(PEER_QUEUE);
            let from = self.id;
            let runtime = self.runtime.clone();
            self.runtime.spawn(async move {
                let permits = Arc::new(Semaphore::new(PEER_IN_FLIGHT));
                while let Some(outbound) = rx.recv().await {
                    let Ok(permit) = permits.clone().acquire_owned().await else {
                        break;
                    };
                    let mut client = client.clone();
                    runtime.spawn(async move {
                        let _permit = permit;
                        if let Some(counter) = outbound.snapshot_sends {
                            counter.inc();
                        }
                        let _ = client
                            .send(PeerMessage {
                                from,
                                message: outbound.payload,
                                to,
                            })
                            .await;
                    });
                }
            });
            self.outbound.insert(to, tx);
        }
        self.outbound.get(&to)
    }

    pub(crate) fn enqueue(
        &mut self,
        to: NodeId,
        payload: Vec<u8>,
        snapshot_sends: Option<Counter>,
    ) {
        if let Some(sender) = self.sender(to) {
            let _ = sender.try_send(Outbound {
                payload,
                snapshot_sends,
            });
        }
    }
}

impl Network for TcpNetwork {
    fn send(&mut self, to: NodeId, payload: Vec<u8>) {
        self.enqueue(to, payload, None);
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
}
