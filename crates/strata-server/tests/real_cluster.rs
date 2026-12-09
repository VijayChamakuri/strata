mod support;

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use prost::Message;
use strata_check::{Kind, Operation, Outcome};
use strata_core::NodeId;
use strata_log::{Log, LogConfig};
use strata_proto::v1::command::Op;
use strata_proto::v1::{
    CommitOffset, CreateTopic, Fetch, FetchOffset, Heartbeat, JoinGroup, Member, MembershipRequest,
    Produce, Reply, TopicRecord,
};
use strata_raft::RaftConfig;
use strata_server::{ClusterConfig, ClusterNode, FsDisk, broker_client, cluster_client};
use support::{Workload, lost_acknowledged_writes, status};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const PARTITIONS: u32 = 3;

struct Slot {
    id: NodeId,
    client: SocketAddr,
    peer: SocketAddr,
    dir: PathBuf,
}

async fn slots(dir: &Path, count: NodeId) -> Vec<Slot> {
    let mut slots = Vec::new();
    for id in 1..=count {
        let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        slots.push(Slot {
            id,
            client: client.local_addr().unwrap(),
            peer: peer.local_addr().unwrap(),
            dir: dir.join(format!("node-{id}")),
        });
    }
    slots
}

async fn start(slot: &Slot, peers: &[Member], catch_up_entries: u64) -> ClusterNode {
    let config = ClusterConfig {
        id: slot.id,
        peers: peers.to_vec(),
        data_dir: slot.dir.clone(),
        raft: RaftConfig {
            snapshot_every: 50,
            catch_up_entries,
            ..RaftConfig::default()
        },
        group_commit: true,
    };
    let client = bind(slot.client).await;
    let peer = bind(slot.peer).await;
    ClusterNode::start(config, client, peer, None).unwrap()
}

async fn bind(addr: SocketAddr) -> TcpListener {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match TcpListener::bind(addr).await {
            Ok(listener) => return listener,
            // A short-lived client connection can hold a released test port as its source port.
            Err(err) if err.kind() == io::ErrorKind::AddrInUse && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!("bind {addr}: {err}"),
        }
    }
}

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !check().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_leader(workload: &Workload) -> NodeId {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(leader) = workload.leader().await {
            return leader.node_id;
        }
        assert!(Instant::now() < deadline, "timed out waiting for a leader");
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

#[derive(Clone)]
struct Topic {
    addrs: Arc<BTreeMap<NodeId, String>>,
    running: Arc<AtomicBool>,
    start: Instant,
    acked: Arc<Mutex<Vec<(u32, TopicRecord)>>>,
    fetched: Arc<Mutex<Vec<(u32, TopicRecord)>>>,
    offsets: Arc<Mutex<Vec<Operation>>>,
    commits: Arc<Mutex<Vec<(u32, u64, u64)>>>,
}

impl Topic {
    fn new(addrs: BTreeMap<NodeId, String>) -> Self {
        Self {
            addrs: Arc::new(addrs),
            running: Arc::new(AtomicBool::new(true)),
            start: Instant::now(),
            acked: Arc::default(),
            fetched: Arc::default(),
            offsets: Arc::default(),
            commits: Arc::default(),
        }
    }

    fn micros(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }

    fn next(&self, id: NodeId) -> NodeId {
        let ids: Vec<NodeId> = self.addrs.keys().copied().collect();
        ids[(ids.iter().position(|&i| i == id).unwrap_or(0) + 1) % ids.len()]
    }

    async fn ask(&self, node: NodeId, op: Op) -> Option<Reply> {
        let mut client = broker_client(&self.addrs[&node]).ok()?;
        let reply = match op {
            Op::CreateTopic(request) => client.create_topic(request).await,
            Op::Produce(request) => client.produce(request).await,
            Op::JoinGroup(request) => client.join_group(request).await,
            Op::Heartbeat(request) => client.heartbeat(request).await,
            Op::CommitOffset(request) => client.commit_offset(request).await,
            other => panic!("not used by this test: {other:?}"),
        };
        reply.ok().map(|r| r.into_inner())
    }

    async fn fetch(&self, node: NodeId, fetch: Fetch) -> Option<Reply> {
        let mut client = broker_client(&self.addrs[&node]).ok()?;
        let reply = client.fetch(fetch).await.ok()?.into_inner();
        reply.ok.then_some(reply)
    }

    async fn fetch_offset(&self, node: NodeId, query: FetchOffset) -> Option<Reply> {
        let mut client = broker_client(&self.addrs[&node]).ok()?;
        let reply = client.fetch_offset(query).await.ok()?.into_inner();
        reply.ok.then_some(reply)
    }

    async fn request(&self, leader: &mut NodeId, op: Op) -> Option<Reply> {
        for _ in 0..4 {
            match self.ask(*leader, op.clone()).await {
                Some(reply) if reply.ok => return Some(reply),
                Some(reply) if reply.leader_hint != 0 => *leader = reply.leader_hint,
                _ => *leader = self.next(*leader),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }

    fn spawn(&self) -> Vec<JoinHandle<()>> {
        let (producer, consumer) = (self.clone(), self.clone());
        vec![
            tokio::spawn(async move { producer.produce().await }),
            tokio::spawn(async move { consumer.consume().await }),
        ]
    }

    async fn stop(&self, handles: Vec<JoinHandle<()>>) {
        self.running.store(false, Ordering::SeqCst);
        for handle in handles {
            handle.await.expect("topic task panicked");
        }
    }

    async fn produce(self) {
        let mut leader = *self.addrs.keys().next().expect("cluster has nodes");
        let mut i = 0;
        while self.running.load(Ordering::SeqCst) {
            i += 1;
            let request = Produce {
                topic: "t".to_string(),
                partition: None,
                key: format!("k{}", i % 5).into_bytes(),
                values: vec![format!("v{i}").into_bytes()],
            };
            let produced = self
                .request(&mut leader, Op::Produce(request.clone()))
                .await;
            if let Some(reply) = produced.filter(|r| r.error.is_empty()) {
                let acked = TopicRecord {
                    offset: reply.offset,
                    key: request.key,
                    value: request.values[0].clone(),
                    ..TopicRecord::default()
                };
                self.acked.lock().unwrap().push((reply.partition, acked));
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn consume(self) {
        let mut leader = *self.addrs.keys().next().expect("cluster has nodes");
        let mut joined: Option<(u64, Vec<u32>)> = None;
        let mut positions = BTreeMap::new();
        while self.running.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let op = match &joined {
                None => Op::JoinGroup(JoinGroup {
                    group: "g".to_string(),
                    member: "m".to_string(),
                    topics: vec!["t".to_string()],
                    session_timeout_ms: 5000,
                }),
                Some(_) => Op::Heartbeat(Heartbeat {
                    group: "g".to_string(),
                    member: "m".to_string(),
                }),
            };
            match self.request(&mut leader, op).await {
                Some(reply) if reply.error.is_empty() => {
                    let partitions = reply.assignment.iter().map(|a| a.partition).collect();
                    if joined.as_ref().is_none_or(|(g, _)| *g != reply.generation) {
                        positions.clear();
                    }
                    joined = Some((reply.generation, partitions));
                }
                Some(_) => joined = None,
                None => continue,
            }
            let (generation, partitions) = joined.clone().expect("joined above");
            for partition in partitions {
                self.consume_partition(&mut leader, generation, partition, &mut positions)
                    .await;
            }
        }
    }

    async fn consume_partition(
        &self,
        leader: &mut NodeId,
        generation: u64,
        partition: u32,
        positions: &mut BTreeMap<u32, u64>,
    ) {
        let key = format!("g/t/{partition}").into_bytes();
        let call = self.micros();
        let Some(&position) = positions.get(&partition) else {
            let query = FetchOffset {
                group: "g".to_string(),
                topic: "t".to_string(),
                partition,
            };
            if let Some(reply) = self.fetch_offset(*leader, query).await {
                let offset = reply.found.then_some(reply.offset);
                positions.insert(partition, offset.unwrap_or(0));
                self.offsets.lock().unwrap().push(Operation {
                    client: 1,
                    call,
                    ret: Some(self.micros()),
                    key,
                    kind: Kind::Get(offset.map(|o| o.to_string().into_bytes())),
                });
            }
            return;
        };
        let fetch = Fetch {
            topic: "t".to_string(),
            partition,
            offset: position,
            max: 20,
        };
        if let Some(reply) = self.fetch(*leader, fetch).await
            && let Some(last) = reply.records.last()
        {
            positions.insert(partition, last.offset + 1);
            let mut fetched = self.fetched.lock().unwrap();
            fetched.extend(reply.records.iter().map(|r| (partition, r.clone())));
            return;
        }
        let commit = CommitOffset {
            group: "g".to_string(),
            generation,
            member: "m".to_string(),
            topic: "t".to_string(),
            partition,
            offset: position,
        };
        let reply = self.request(leader, Op::CommitOffset(commit)).await;
        let accepted = reply.is_some_and(|r| r.error.is_empty());
        if accepted {
            self.commits
                .lock()
                .unwrap()
                .push((partition, generation, position));
        }
        self.offsets.lock().unwrap().push(Operation {
            client: 1,
            call,
            ret: accepted.then(|| self.micros()),
            key,
            kind: Kind::Put(position.to_string().into_bytes()),
        });
    }

    async fn records(&self, leader: NodeId) -> BTreeMap<u32, Vec<TopicRecord>> {
        let mut records = BTreeMap::new();
        for partition in 0..PARTITIONS {
            let fetch = Fetch {
                topic: "t".to_string(),
                partition,
                offset: 0,
                max: u32::MAX,
            };
            let reply = self.fetch(leader, fetch).await.expect("final fetch");
            records.insert(partition, reply.records);
        }
        records
    }

    fn check(&self, records: &BTreeMap<u32, Vec<TopicRecord>>) {
        for (partition, acked) in self.acked.lock().unwrap().iter() {
            let record = &records[partition][acked.offset as usize];
            assert_eq!((&record.key, &record.value), (&acked.key, &acked.value));
        }
        for (partition, record) in self.fetched.lock().unwrap().iter() {
            assert_eq!(&records[partition][record.offset as usize], record);
        }
        let commits = self.commits.lock().unwrap();
        for (i, (partition, generation, offset)) in commits.iter().enumerate() {
            let earlier = commits[..i]
                .iter()
                .filter(|c| (c.0, c.1) == (*partition, *generation));
            assert!(
                earlier.clone().all(|c| c.2 <= *offset),
                "offset moved backward"
            );
        }
        let offsets = self.offsets.lock().unwrap();
        assert_eq!(strata_check::check(&offsets, 10_000_000), Outcome::Ok);
        assert!(!commits.is_empty() && self.acked.lock().unwrap().len() > 50);
    }
}

fn partitions_on_disk(dir: &Path) -> BTreeMap<u32, Vec<TopicRecord>> {
    let config = LogConfig::default();
    (0..PARTITIONS)
        .map(|partition| {
            let disk = FsDisk::open(dir.join(format!("topics/t-{partition}"))).unwrap();
            let log = Log::open(disk, config).unwrap();
            let records = log
                .read(0, usize::MAX)
                .unwrap()
                .into_iter()
                .map(|(offset, payload)| TopicRecord {
                    offset,
                    ..TopicRecord::decode(payload.as_slice()).unwrap()
                })
                .collect();
            (partition, records)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_sockets_pass_the_same_checks() {
    let catch_up_entries = 50;
    let dir = tempfile::tempdir().unwrap();
    let slots = slots(dir.path(), 4).await;
    let peers = members(&slots, &[1, 2, 3]);
    let mut nodes: BTreeMap<NodeId, ClusterNode> = BTreeMap::new();
    for slot in &slots {
        nodes.insert(slot.id, start(slot, &peers, catch_up_entries).await);
    }
    let addrs: BTreeMap<NodeId, String> =
        slots.iter().map(|s| (s.id, s.client.to_string())).collect();
    let workload = Workload::new(addrs.clone());
    let mut leader = wait_leader(&workload).await;
    let topic = Topic::new(addrs);
    let create = Op::CreateTopic(CreateTopic {
        name: "t".to_string(),
        partitions: PARTITIONS,
        compact: false,
    });
    let created = topic.request(&mut leader, create).await.unwrap();
    assert_eq!(created.error, "");
    eventually(
        "the initial voters to apply the topic creation",
        async || workload.converged(&[1, 2, 3]).await,
    )
    .await;
    nodes.remove(&3).unwrap().stop().await.unwrap();
    let disk = FsDisk::open(&slots[2].dir).unwrap();
    let stopped_at = Log::open(disk, LogConfig::default()).unwrap().next_offset();
    let clients = workload.spawn(3);
    let topic_tasks = topic.spawn();
    eventually(
        "the leader to checkpoint past node 3's retained entries",
        async || {
            workload
                .leader()
                .await
                .is_some_and(|s| s.snapshot_index.saturating_sub(catch_up_entries) > stopped_at)
        },
    )
    .await;
    nodes.insert(3, start(&slots[2], &peers, catch_up_entries).await);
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
    topic.stop(topic_tasks).await;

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
    let records = topic.records(leader.node_id).await;
    topic.check(&records);
    for node in nodes.into_values() {
        node.stop().await.unwrap();
    }
    for slot in &slots {
        for (partition, on_disk) in partitions_on_disk(&slot.dir) {
            let leader = &records[&partition];
            assert!(
                on_disk.len() <= leader.len(),
                "node {} has extra records",
                slot.id
            );
            assert_eq!(
                on_disk,
                leader[..on_disk.len()],
                "node {} {partition}",
                slot.id
            );
            if slot.id != 3 {
                assert_eq!(on_disk.len(), leader.len(), "voter {} lags", slot.id);
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_follower_installs_snapshot_larger_than_four_mib() {
    let dir = tempfile::tempdir().unwrap();
    let slots = slots(dir.path(), 3).await;
    let peers = members(&slots, &[1, 2, 3]);
    let mut nodes = Vec::new();
    for slot in &slots {
        nodes.push(start(slot, &peers, 50).await);
    }
    let workload = Workload::new(slots.iter().map(|s| (s.id, s.client.to_string())).collect());
    let leader = wait_leader(&workload).await;
    let addr = slots[leader as usize - 1].client.to_string();
    let stopped = (leader % 3) as usize;
    nodes.remove(stopped).stop().await.unwrap();
    let term = status(&addr).await.unwrap().term;
    let clients = workload.spawn(1);
    let mut broker = broker_client(&addr).unwrap();
    let created = broker
        .create_topic(CreateTopic {
            name: "large".into(),
            partitions: 1,
            compact: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(created.ok && created.error.is_empty());
    for seq in 0..80u8 {
        let reply = broker
            .produce(Produce {
                topic: "large".into(),
                partition: Some(0),
                key: vec![seq],
                values: vec![vec![seq; 96 * 1024]],
            })
            .await
            .unwrap()
            .into_inner();
        assert!(reply.ok && reply.error.is_empty());
        assert_eq!(reply.offset, u64::from(seq));
    }
    let target = status(&addr).await.unwrap().applied;
    eventually("a snapshot covering all acknowledged records", async || {
        status(&addr)
            .await
            .is_some_and(|s| s.snapshot_index >= target)
    })
    .await;
    nodes.push(start(&slots[stopped], &peers, 50).await);
    eventually(
        "the restarted follower to install the snapshot",
        async || {
            status(&slots[stopped].client.to_string())
                .await
                .is_some_and(|s| s.snapshots_installed > 0 && s.applied >= target)
        },
    )
    .await;
    workload.stop(clients).await;
    eventually("all three state machines to converge", async || {
        workload.converged(&[1, 2, 3]).await
    })
    .await;
    let finals = workload.final_reads().await;
    assert_eq!(workload.check(), Outcome::Ok);
    assert_eq!(
        lost_acknowledged_writes(&workload.history.lock().unwrap(), &finals),
        0
    );
    assert_eq!(status(&addr).await.unwrap().term, term);
    for node in nodes {
        node.stop().await.unwrap();
    }
    let disk = FsDisk::open(slots[stopped].dir.join("topics/large-0")).unwrap();
    let partition = Log::open(disk, LogConfig::default()).unwrap();
    let records = partition.read(0, usize::MAX).unwrap();
    assert_eq!(records.len(), 80);
    for (seq, (offset, payload)) in records.into_iter().enumerate() {
        let record = TopicRecord::decode(payload.as_slice()).unwrap();
        assert_eq!(offset, seq as u64);
        assert_eq!(record.key, [seq as u8]);
        assert_eq!(record.value, vec![seq as u8; 96 * 1024]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_follower_catches_up_from_the_log_while_writes_continue() {
    let window = RaftConfig::default().catch_up_entries;
    let dir = tempfile::tempdir().unwrap();
    let slots = slots(dir.path(), 3).await;
    let peers = members(&slots, &[1, 2, 3]);
    let mut nodes = Vec::new();
    for slot in &slots {
        nodes.push(start(slot, &peers, window).await);
    }
    let addrs: BTreeMap<NodeId, String> =
        slots.iter().map(|s| (s.id, s.client.to_string())).collect();
    let workload = Workload::new(addrs.clone());
    let mut leader = wait_leader(&workload).await;
    let topic = Topic::new(addrs);
    let create = Op::CreateTopic(CreateTopic {
        name: "bulk".into(),
        partitions: 1,
        compact: false,
    });
    let created = topic.request(&mut leader, create).await.unwrap();
    assert_eq!(created.error, "");
    let addr = slots[leader as usize - 1].client.to_string();
    let clients = workload.spawn(3);
    let stopped = (leader % 3) as usize;
    nodes.remove(stopped).stop().await.unwrap();
    let writers: Vec<_> = (0..8u8)
        .map(|writer| {
            let topic = topic.clone();
            tokio::spawn(async move {
                let mut leader = leader;
                for _ in 0..window / 8 + 100 {
                    let produce = Op::Produce(Produce {
                        topic: "bulk".into(),
                        partition: Some(0),
                        key: vec![writer],
                        values: vec![vec![writer; 4096]],
                    });
                    let deadline = Instant::now() + Duration::from_secs(15);
                    while topic
                        .request(&mut leader, produce.clone())
                        .await
                        .is_none_or(|reply| !reply.error.is_empty())
                    {
                        assert!(Instant::now() < deadline, "timed out producing to bulk");
                    }
                }
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap();
    }
    let target = status(&addr).await.unwrap().commit;
    eventually("a snapshot past the catch-up window", async || {
        status(&addr)
            .await
            .is_some_and(|s| s.snapshot_index >= target)
    })
    .await;
    let term = status(&addr).await.unwrap().term;
    nodes.push(start(&slots[stopped], &peers, window).await);
    let follower = slots[stopped].client.to_string();
    eventually(
        "the restarted follower to catch up while writes continue",
        async || {
            let Some(leader) = status(&addr).await else {
                return false;
            };
            status(&follower)
                .await
                .is_some_and(|s| s.applied >= leader.commit)
        },
    )
    .await;
    workload.stop(clients).await;
    eventually("all three state machines to converge", async || {
        workload.converged(&[1, 2, 3]).await
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut sent = 0;
    for slot in &slots {
        sent += status(&slot.client.to_string())
            .await
            .unwrap()
            .snapshots_sent;
    }
    let installed = status(&follower).await.unwrap().snapshots_installed;
    assert!(installed >= 1);
    if status(&addr).await.unwrap().term == term {
        assert_eq!((sent, installed), (1, 1));
    }
    let finals = workload.final_reads().await;
    assert_eq!(workload.check(), Outcome::Ok);
    assert_eq!(
        lost_acknowledged_writes(&workload.history.lock().unwrap(), &finals),
        0
    );
    for node in nodes {
        node.stop().await.unwrap();
    }
}
