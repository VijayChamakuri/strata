mod support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use strata_check::Outcome;
use strata_core::NodeId;
use strata_proto::v1::{Member, MembershipRequest};
use strata_raft::RaftConfig;
use strata_server::{ClusterConfig, ClusterNode, cluster_client};
use support::{Workload, lost_acknowledged_writes, status};
use tokio::net::TcpListener;

struct Slot {
    id: NodeId,
    client: SocketAddr,
    peer: SocketAddr,
    dir: PathBuf,
}

async fn start(slot: &Slot, peers: &[Member]) -> ClusterNode {
    let config = ClusterConfig {
        id: slot.id,
        peers: peers.to_vec(),
        data_dir: slot.dir.clone(),
        raft: RaftConfig {
            snapshot_every: 50,
            ..RaftConfig::default()
        },
        group_commit: true,
    };
    let client = TcpListener::bind(slot.client).await.unwrap();
    let peer = TcpListener::bind(slot.peer).await.unwrap();
    ClusterNode::start(config, client, peer).unwrap()
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn members(slots: &[Slot], ids: &[NodeId]) -> Vec<Member> {
    ids.iter()
        .map(|&id| Member {
            id,
            addr: slots[id as usize - 1].peer.to_string(),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_sockets_pass_the_same_checks() {
    let dir = tempfile::tempdir().unwrap();
    let mut slots = Vec::new();
    for id in 1..=4 {
        let client = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let peer = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        slots.push(Slot {
            id,
            client,
            peer,
            dir: dir.path().join(format!("node-{id}")),
        });
    }
    let peers = members(&slots, &[1, 2, 3]);
    let mut nodes: BTreeMap<NodeId, ClusterNode> = BTreeMap::new();
    for slot in &slots {
        nodes.insert(slot.id, start(slot, &peers).await);
    }
    let workload = Workload::new(slots.iter().map(|s| (s.id, s.client.to_string())).collect());
    eventually("a leader", async || workload.leader().await.is_some()).await;
    let clients = workload.spawn(3);

    tokio::time::sleep(Duration::from_secs(1)).await;
    nodes.remove(&3).unwrap().stop().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    nodes.insert(3, start(&slots[2], &peers).await);
    eventually("node 3 to install a snapshot", async || {
        status(&slots[2].client.to_string())
            .await
            .is_some_and(|s| s.snapshots_installed > 0)
    })
    .await;

    let change = MembershipRequest {
        voters: members(&slots, &[1, 2, 4]),
    };
    eventually("the membership change", async || {
        let Some(leader) = workload.leader().await else {
            return false;
        };
        let addr = slots[leader.node_id as usize - 1].client.to_string();
        let mut client = cluster_client(&addr).unwrap();
        client
            .change_membership(change.clone())
            .await
            .is_ok_and(|r| r.into_inner().ok)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    workload.stop(clients).await;

    eventually("voters 1, 2 and 4 to converge", async || {
        workload.converged(&[1, 2, 4]).await
    })
    .await;
    let finals = workload.final_reads().await;
    assert_eq!(workload.check(), Outcome::Ok);
    assert_eq!(workload.terms_with_two_leaders(), 0);
    assert_eq!(
        lost_acknowledged_writes(&workload.history.lock().unwrap(), &finals),
        0
    );
    let (completed, _) = workload.counts();
    assert!(completed > 100, "only {completed} ops completed");

    let mut committed = BTreeMap::new();
    for slot in &slots {
        let status = status(&slot.client.to_string()).await.unwrap();
        let membership = status.committed_membership.unwrap();
        let agreed = committed
            .entry(status.committed_membership_index)
            .or_insert_with(|| membership.clone());
        assert_eq!(
            *agreed, membership,
            "node {} disagrees on a committed config",
            slot.id
        );
    }
    let leader = workload.leader().await.unwrap();
    let voters: Vec<NodeId> = leader
        .committed_membership
        .unwrap()
        .voters
        .iter()
        .map(|m| m.id)
        .collect();
    assert_eq!(voters, [1, 2, 4]);
    for node in nodes.into_values() {
        node.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_restarted_on_the_same_ports_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let mut slots = Vec::new();
    for id in 1..=3 {
        let client = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let peer = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        slots.push(Slot {
            id,
            client,
            peer,
            dir: dir.path().join(format!("node-{id}")),
        });
    }
    let peers = members(&slots, &[1, 2, 3]);
    let mut nodes = Vec::new();
    for slot in &slots {
        nodes.push(start(slot, &peers).await);
    }
    let workload = Workload::new(slots.iter().map(|s| (s.id, s.client.to_string())).collect());
    eventually("a leader", async || workload.leader().await.is_some()).await;
    let clients = workload.spawn(1);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stopped = workload.leader().await.unwrap().node_id % 3;
    nodes.remove(stopped as usize).stop().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    nodes.push(start(&slots[stopped as usize], &peers).await);
    tokio::time::sleep(Duration::from_millis(500)).await;
    workload.stop(clients).await;
    let target = workload.leader().await.unwrap().commit;
    eventually("the restarted node to catch up", async || {
        status(&slots[stopped as usize].client.to_string())
            .await
            .is_some_and(|s| s.applied >= target)
    })
    .await;
    for node in nodes {
        node.stop().await.unwrap();
    }
}
