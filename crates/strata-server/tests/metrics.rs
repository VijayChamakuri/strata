use std::net::SocketAddr;
use std::time::{Duration, Instant};

use strata_proto::v1::{GetRequest, Member, PutRequest, StatusRequest};
use strata_raft::RaftConfig;
use strata_server::{ClusterConfig, ClusterNode, cluster_client};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn http_get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    stream.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_endpoint_exposes_all_cluster_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let mut client_addrs = Vec::new();
    let mut peer_addrs = Vec::new();
    let mut metrics_addrs = Vec::new();
    let mut listeners = Vec::new();
    for _ in 0..3 {
        let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let metrics = TcpListener::bind("127.0.0.1:0").await.unwrap();
        client_addrs.push(client.local_addr().unwrap());
        peer_addrs.push(peer.local_addr().unwrap());
        metrics_addrs.push(metrics.local_addr().unwrap());
        listeners.push((client, peer, metrics));
    }
    let peers: Vec<Member> = (1..=3)
        .map(|id| Member {
            id,
            addr: peer_addrs[id as usize - 1].to_string(),
        })
        .collect();
    let mut nodes = Vec::new();
    for (idx, (client, peer, metrics)) in listeners.into_iter().enumerate() {
        let id = idx as u64 + 1;
        let config = ClusterConfig {
            id,
            peers: peers.clone(),
            data_dir: dir.path().join(format!("node-{id}")),
            raft: RaftConfig {
                snapshot_every: 5,
                ..RaftConfig::default()
            },
            group_commit: true,
        };
        nodes.push(ClusterNode::start(config, client, peer, Some(metrics)).unwrap());
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let leader_idx = loop {
        assert!(Instant::now() < deadline, "no leader elected");
        let mut found = None;
        for (idx, addr) in client_addrs.iter().enumerate() {
            let Ok(mut client) = cluster_client(&addr.to_string()) else {
                continue;
            };
            if client
                .status(StatusRequest {})
                .await
                .is_ok_and(|r| r.into_inner().leader)
            {
                found = Some(idx);
                break;
            }
        }
        if let Some(idx) = found {
            break idx;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let mut client = cluster_client(&client_addrs[leader_idx].to_string()).unwrap();
    for op_id in 1..=8 {
        let put = client
            .put(PutRequest {
                client_id: 1,
                op_id,
                key: b"k".to_vec(),
                value: format!("v{op_id}").into_bytes(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(put.ok);
    }
    let get = client
        .get(GetRequest {
            client_id: 1,
            op_id: 9,
            key: b"k".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(get.ok && get.found);

    let health = http_get(metrics_addrs[leader_idx], "/healthz").await;
    assert!(health.starts_with("HTTP/1.1 200 OK"));

    let body = http_get(metrics_addrs[leader_idx], "/metrics").await;
    assert!(body.starts_with("HTTP/1.1 200 OK"), "{body}");
    for metric in [
        "strata_raft_term",
        "strata_raft_role",
        "strata_raft_leader_id",
        "strata_raft_commit_index",
        "strata_raft_applied_index",
        "strata_log_bytes",
        "strata_snapshots_total",
        "strata_install_snapshot_sends_total",
        "strata_snapshot_ship_duration_seconds_sum",
        "strata_snapshot_ship_max_seconds",
        "strata_snapshot_ship_max_bytes",
        "strata_leader_changes_total",
        "strata_proposals_total",
        "strata_fsync_duration_seconds_bucket",
        "strata_client_request_duration_seconds_bucket",
        "rpc=\"put\"",
        "rpc=\"get\"",
        "strata_membership_voters",
    ] {
        assert!(body.contains(metric), "missing metric {metric} in:\n{body}");
    }

    for node in nodes {
        node.stop().await.unwrap();
    }
}
