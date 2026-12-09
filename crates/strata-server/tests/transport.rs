use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use strata_core::Network;
use strata_proto::v1::peer_server::{Peer, PeerServer};
use strata_proto::v1::{
    Member, PeerAck, PeerMessage, SnapshotChunk, SnapshotHeader, SnapshotStatus,
};
use strata_server::{TcpNetwork, tcp_incoming};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

struct SlowPeer {
    delay: Duration,
    received: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl Peer for SlowPeer {
    async fn probe_snapshot(
        &self,
        _: Request<SnapshotHeader>,
    ) -> Result<Response<SnapshotStatus>, Status> {
        Err(Status::unimplemented("send only"))
    }

    async fn transfer_snapshot(
        &self,
        _: Request<tonic::Streaming<SnapshotChunk>>,
    ) -> Result<Response<PeerAck>, Status> {
        Err(Status::unimplemented("send only"))
    }

    async fn send(&self, _: Request<PeerMessage>) -> Result<Response<PeerAck>, Status> {
        tokio::time::sleep(self.delay).await;
        self.received.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(PeerAck {}))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_sends_are_pipelined_under_high_rtt() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(AtomicUsize::new(0));
    let (shutdown, mut signal) = watch::channel(false);
    let server = tokio::spawn({
        let received = received.clone();
        async move {
            let _ = Server::builder()
                .add_service(PeerServer::new(SlowPeer {
                    delay: Duration::from_millis(120),
                    received,
                }))
                .serve_with_incoming_shutdown(tcp_incoming(listener), async move {
                    let _ = signal.changed().await;
                })
                .await;
        }
    });

    let (_tx, rx) = mpsc::channel();
    let mut net = TcpNetwork::new(1, rx, tokio::runtime::Handle::current());
    net.learn(&[Member {
        id: 2,
        addr: addr.to_string(),
    }]);

    let start = Instant::now();
    for i in 0u8..8 {
        net.send(2, vec![i]);
    }
    let deadline = Instant::now() + Duration::from_millis(500);
    while received.load(Ordering::SeqCst) < 8 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let elapsed = start.elapsed();
    let count = received.load(Ordering::SeqCst);
    let _ = shutdown.send(true);
    let _ = server.await;
    assert_eq!(
        count, 8,
        "only {count}/8 messages delivered within {elapsed:?}; peer sends are serialized"
    );
}

#[tokio::test]
async fn accepted_client_and_peer_sockets_set_tcp_nodelay() {
    let raw_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raw_addr = raw_listener.local_addr().unwrap();
    let mut raw = TcpIncoming::from(raw_listener);
    let _raw_conn = TcpStream::connect(raw_addr).await.unwrap();
    let raw_accepted = raw.next().await.unwrap().unwrap();
    assert!(!raw_accepted.nodelay().unwrap());

    for _ in ["client", "peer"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = tcp_incoming(listener);
        let _conn = TcpStream::connect(addr).await.unwrap();
        let accepted = incoming.next().await.unwrap().unwrap();
        assert!(accepted.nodelay().unwrap());
    }
}
