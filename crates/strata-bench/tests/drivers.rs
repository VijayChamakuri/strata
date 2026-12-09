use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use strata_bench::etcd::EtcdDriver;
use strata_bench::etcd::etcdserverpb::kv_server::{Kv, KvServer};
use strata_bench::etcd::etcdserverpb::maintenance_server::{Maintenance, MaintenanceServer};
use strata_bench::etcd::etcdserverpb::{
    PutRequest, PutResponse, RangeRequest, RangeResponse, ResponseHeader, StatusRequest,
    StatusResponse,
};
use strata_bench::etcd::mvccpb::KeyValue;
use strata_bench::kafka::{
    KafkaDriver, decode_record_batches, encode_record_batch, put_string, put_varint, read_varint,
};
use strata_bench::report::grpc_error_kind;
use strata_bench::strata::StrataDriver;
use strata_bench::workload::{
    KvDriver, LogDriver, run_kv_read, run_kv_write, run_log_consume, run_log_produce, run_recovery,
};
use strata_log::{FsyncPolicy, LogConfig};
use strata_proto::v1::Member;
use strata_raft::RaftConfig;
use strata_server::{ClusterConfig, ClusterNode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
struct FakeEtcd {
    store: Arc<Mutex<BTreeMap<Vec<u8>, Vec<u8>>>>,
    member_id: u64,
    leader_id: u64,
    put_delay: Duration,
}

#[tonic::async_trait]
impl Kv for FakeEtcd {
    async fn range(
        &self,
        request: Request<RangeRequest>,
    ) -> Result<Response<RangeResponse>, Status> {
        let req = request.into_inner();
        assert!(!req.serializable);
        let store = self.store.lock().unwrap();
        let kvs = store
            .get(&req.key)
            .map(|v| {
                vec![KeyValue {
                    key: req.key,
                    value: v.clone(),
                    ..KeyValue::default()
                }]
            })
            .unwrap_or_default();
        Ok(Response::new(RangeResponse {
            header: Some(ResponseHeader {
                member_id: self.member_id,
                ..ResponseHeader::default()
            }),
            count: kvs.len() as i64,
            kvs,
            more: false,
        }))
    }

    async fn put(&self, request: Request<PutRequest>) -> Result<Response<PutResponse>, Status> {
        if !self.put_delay.is_zero() {
            tokio::time::sleep(self.put_delay).await;
        }
        let req = request.into_inner();
        self.store.lock().unwrap().insert(req.key, req.value);
        Ok(Response::new(PutResponse {
            header: Some(ResponseHeader {
                member_id: self.member_id,
                ..ResponseHeader::default()
            }),
            prev_kv: None,
        }))
    }
}

#[tonic::async_trait]
impl Maintenance for FakeEtcd {
    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        Ok(Response::new(StatusResponse {
            header: Some(ResponseHeader {
                member_id: self.member_id,
                ..ResponseHeader::default()
            }),
            leader: self.leader_id,
            version: "3.7.4-fake".to_string(),
            ..StatusResponse::default()
        }))
    }
}

async fn retry_not_leader<T>(
    mut operation: impl AsyncFnMut() -> Result<T, String>,
) -> Result<T, String> {
    loop {
        match operation().await {
            Err(error) if error == "strata:NotLeader" => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            result => return result,
        }
    }
}

#[tokio::test]
async fn strata_driver_completes_kv_and_log_ops_against_real_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let mut client_listeners = Vec::new();
    let mut peer_listeners = Vec::new();
    let mut client_addrs = Vec::new();
    let mut members = Vec::new();
    for id in 1..=3u64 {
        let cl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        client_addrs.push(cl.local_addr().unwrap().to_string());
        members.push(Member {
            id,
            addr: pl.local_addr().unwrap().to_string(),
        });
        client_listeners.push(cl);
        peer_listeners.push(pl);
    }
    let mut nodes = Vec::new();
    for (idx, (cl, pl)) in client_listeners.into_iter().zip(peer_listeners).enumerate() {
        let id = idx as u64 + 1;
        let config = ClusterConfig {
            id,
            peers: members.clone(),
            data_dir: dir.path().join(format!("node-{id}")),
            raft: RaftConfig {
                log: LogConfig {
                    fsync: FsyncPolicy::Never,
                    ..LogConfig::default()
                },
                ..RaftConfig::default()
            },
            group_commit: true,
        };
        nodes.push(ClusterNode::start(config, cl, pl, None).unwrap());
    }
    let driver = StrataDriver::connect(client_addrs.clone()).unwrap();

    tokio::time::timeout(Duration::from_secs(30), async {
        let leader = loop {
            if let Ok(leader) = driver.leader_endpoint().await {
                break leader;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(client_addrs.contains(&leader));

        let value = vec![b'v'; 256];
        for op_id in 1..=16 {
            tokio::try_join!(
                retry_not_leader(async || {
                    driver.put(1, op_id, b"key-1".to_vec(), value.clone()).await
                }),
                retry_not_leader(async || {
                    driver.put(2, op_id, b"key-2".to_vec(), value.clone()).await
                }),
            )
            .unwrap();
        }
        for (client_id, key) in [(1, b"key-1"), (2, b"key-2")] {
            let read = retry_not_leader(async || driver.get(client_id, 17, key.to_vec()).await)
                .await
                .unwrap();
            assert_eq!(read.as_deref(), Some(value.as_slice()));
        }

        let topic = "bench-log";
        retry_not_leader(async || driver.create_topic(topic, 3).await)
            .await
            .unwrap();
        for partition in 0..3 {
            let records: Vec<_> = (0..16u8)
                .map(|offset| (u64::from(offset), vec![offset; 1024]))
                .collect();
            for (expected, value) in &records {
                let offset = retry_not_leader(async || {
                    driver
                        .produce(topic, partition, b"key".to_vec(), value.clone())
                        .await
                })
                .await
                .unwrap();
                assert_eq!(offset, *expected);
            }
            assert_eq!(
                retry_not_leader(async || driver.fetch(topic, partition, 0, 16).await)
                    .await
                    .unwrap(),
                records
            );
        }

        let status = driver.raft_status().await;
        let raft = status.as_array().unwrap();
        assert_eq!(raft.len(), 3);
        assert!(raft.iter().all(|n| n["term"].as_u64() >= Some(1)));
        assert_eq!(raft.iter().filter(|n| n["leader"] == true).count(), 1);
    })
    .await
    .expect("cluster did not complete the requested operations in 30 seconds");

    for node in nodes {
        node.stop().await.unwrap();
    }
}

#[tokio::test]
async fn etcd_driver_runs_kv_workloads_and_leader_lookup_against_fake() {
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = listener1.local_addr().unwrap().to_string();
    let addr2 = listener2.local_addr().unwrap().to_string();
    let shared = Arc::new(Mutex::new(BTreeMap::new()));
    let svc1 = FakeEtcd {
        store: Arc::clone(&shared),
        member_id: 1,
        leader_id: 2,
        put_delay: Duration::ZERO,
    };
    let svc2 = FakeEtcd {
        store: Arc::clone(&shared),
        member_id: 2,
        leader_id: 2,
        put_delay: Duration::ZERO,
    };
    let h1 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(KvServer::new(svc1.clone()))
            .add_service(MaintenanceServer::new(svc1))
            .serve_with_incoming(TcpIncoming::from(listener1))
            .await;
    });
    let h2 = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(KvServer::new(svc2.clone()))
            .add_service(MaintenanceServer::new(svc2))
            .serve_with_incoming(TcpIncoming::from(listener2))
            .await;
    });

    let driver = EtcdDriver::connect(vec![addr1, addr2.clone()]).unwrap();
    assert_eq!(driver.leader_endpoint().await.unwrap(), addr2);

    let write_res = run_kv_write(
        driver.clone(),
        2,
        256,
        Duration::from_millis(20),
        Duration::from_millis(100),
    )
    .await;
    assert!(write_res.ops > 0);
    assert_eq!(write_res.errors, 0);

    let read_res = run_kv_read(
        driver.clone(),
        2,
        256,
        Duration::from_millis(20),
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert!(read_res.ops > 0);
    assert_eq!(read_res.errors, 0);

    let rec_res = run_recovery(
        driver.clone(),
        2,
        2,
        256,
        "true {endpoint}",
        "true {endpoint}",
    )
    .await
    .unwrap();
    assert_eq!(rec_res.kills, 2);
    assert_eq!(rec_res.recovery_ms.samples.len(), 2);
    assert!(rec_res.background_ops > 0);

    h1.abort();
    h2.abort();
}

#[derive(Default)]
struct FakeKafkaState {
    producer_sockets: BTreeMap<String, BTreeMap<std::net::SocketAddr, u64>>,
    topics: BTreeMap<String, Vec<Vec<Vec<u8>>>>,
}

async fn spawn_fake_kafka() -> (
    String,
    Arc<Mutex<FakeKafkaState>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let observed = Arc::new(Mutex::new(FakeKafkaState::default()));
    let state = observed.clone();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, peer)) = listener.accept().await {
            let state = Arc::clone(&state);
            let port = i32::from(addr.port());
            tokio::spawn(async move {
                loop {
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).await.is_err() {
                        break;
                    }
                    let len = i32::from_be_bytes(len_buf) as usize;
                    let mut req = BytesMut::zeroed(len);
                    if stream.read_exact(&mut req).await.is_err() {
                        break;
                    }
                    let api_key = req.get_i16();
                    let _api_ver = req.get_i16();
                    let cid = req.get_i32();
                    let cid_len = req.get_i16();
                    if cid_len > 0 {
                        req.advance(cid_len as usize);
                    }
                    let mut resp = BytesMut::new();
                    resp.put_i32(cid);
                    match api_key {
                        3 => {
                            let topic_count = req.get_i32();
                            let mut req_topics = Vec::new();
                            for _ in 0..topic_count {
                                let sl = req.get_i16() as usize;
                                req_topics
                                    .push(String::from_utf8(req.split_to(sl).to_vec()).unwrap());
                            }
                            resp.put_i32(1);
                            resp.put_i32(1);
                            put_string(&mut resp, "127.0.0.1");
                            resp.put_i32(port);
                            resp.put_i16(-1);
                            resp.put_i32(1);
                            let guard = state.lock().unwrap();
                            let names: Vec<String> = if req_topics.is_empty() {
                                guard.topics.keys().cloned().collect()
                            } else {
                                req_topics
                            };
                            resp.put_i32(names.len() as i32);
                            for name in names {
                                if let Some(parts) = guard.topics.get(&name) {
                                    resp.put_i16(0);
                                    put_string(&mut resp, &name);
                                    resp.put_u8(0);
                                    resp.put_i32(parts.len() as i32);
                                    for p in 0..parts.len() {
                                        resp.put_i16(0);
                                        resp.put_i32(p as i32);
                                        resp.put_i32(1);
                                        resp.put_i32(1);
                                        resp.put_i32(1);
                                        resp.put_i32(1);
                                        resp.put_i32(1);
                                    }
                                } else {
                                    resp.put_i16(3);
                                    put_string(&mut resp, &name);
                                    resp.put_u8(0);
                                    resp.put_i32(0);
                                }
                            }
                        }
                        19 => {
                            let count = req.get_i32();
                            let mut created = Vec::new();
                            for _ in 0..count {
                                let sl = req.get_i16() as usize;
                                let name = String::from_utf8(req.split_to(sl).to_vec()).unwrap();
                                let parts = req.get_i32() as usize;
                                let _rf = req.get_i16();
                                let _assign = req.get_i32();
                                let _cfg = req.get_i32();
                                state
                                    .lock()
                                    .unwrap()
                                    .topics
                                    .entry(name.clone())
                                    .or_insert_with(|| vec![Vec::new(); parts]);
                                created.push(name);
                            }
                            resp.put_i32(created.len() as i32);
                            for name in created {
                                put_string(&mut resp, &name);
                                resp.put_i16(0);
                            }
                        }
                        0 => {
                            let tx_len = req.get_i16();
                            if tx_len > 0 {
                                req.advance(tx_len as usize);
                            }
                            let acks = req.get_i16();
                            assert_eq!(acks, -1);
                            let _timeout = req.get_i32();
                            let _tcount = req.get_i32();
                            let sl = req.get_i16() as usize;
                            let name = String::from_utf8(req.split_to(sl).to_vec()).unwrap();
                            let _pcount = req.get_i32();
                            let part = req.get_i32() as usize;
                            let blen = req.get_i32() as usize;
                            let mut batch = req.split_to(blen).to_vec();
                            let offset = {
                                let mut guard = state.lock().unwrap();
                                *guard
                                    .producer_sockets
                                    .entry(name.clone())
                                    .or_default()
                                    .entry(peer)
                                    .or_default() += 1;
                                let log = &mut guard.topics.get_mut(&name).unwrap()[part];
                                let off = log.len() as i64;
                                batch[..8].copy_from_slice(&off.to_be_bytes());
                                log.push(batch);
                                off
                            };
                            resp.put_i32(1);
                            put_string(&mut resp, &name);
                            resp.put_i32(1);
                            resp.put_i32(part as i32);
                            resp.put_i16(0);
                            resp.put_i64(offset);
                            resp.put_i64(-1);
                            resp.put_i32(0);
                        }
                        1 => {
                            let _replica = req.get_i32();
                            let _max_wait = req.get_i32();
                            let _min_bytes = req.get_i32();
                            let _max_bytes = req.get_i32();
                            let _iso = req.get_i8();
                            let _tcount = req.get_i32();
                            let sl = req.get_i16() as usize;
                            let name = String::from_utf8(req.split_to(sl).to_vec()).unwrap();
                            let _pcount = req.get_i32();
                            let part = req.get_i32() as usize;
                            let offset = req.get_i64() as usize;
                            let _pmax = req.get_i32();
                            let (hwm, payload) = {
                                let guard = state.lock().unwrap();
                                let log = &guard.topics.get(&name).unwrap()[part];
                                let mut out = Vec::new();
                                for batch in log.iter().skip(offset) {
                                    out.extend_from_slice(batch);
                                }
                                (log.len() as i64, out)
                            };
                            resp.put_i32(0);
                            resp.put_i32(1);
                            put_string(&mut resp, &name);
                            resp.put_i32(1);
                            resp.put_i32(part as i32);
                            resp.put_i16(0);
                            resp.put_i64(hwm);
                            resp.put_i64(hwm);
                            resp.put_i32(0);
                            resp.put_i32(payload.len() as i32);
                            resp.put_slice(&payload);
                        }
                        _ => break,
                    }
                    let mut framed = BytesMut::with_capacity(4 + resp.len());
                    framed.put_i32(resp.len() as i32);
                    framed.put_slice(&resp);
                    if stream.write_all(&framed).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    (addr.to_string(), observed, handle)
}

#[test]
fn kafka_varint_and_record_batch_round_trip() {
    for n in [0i64, 1, -1, 63, -64, 1024, -1024, 100_000] {
        let mut buf = Vec::new();
        put_varint(&mut buf, n);
        let (decoded, len) = read_varint(&buf).unwrap();
        assert_eq!(decoded, n);
        assert_eq!(len, buf.len());
    }
    let mut batch = encode_record_batch(b"k", b"payload");
    batch[..8].copy_from_slice(&42i64.to_be_bytes());
    let records = decode_record_batches(&batch, 0, 10).unwrap();
    assert_eq!(records, vec![(42, b"payload".to_vec())]);
}

#[tokio::test]
async fn kafka_driver_runs_produce_and_consume_against_fake_broker() {
    let (addr, observed, handle) = spawn_fake_kafka().await;
    let driver = KafkaDriver::connect(vec![addr]).unwrap();

    driver.create_topic("smoke", 3).await.unwrap();
    let off = driver
        .produce("smoke", 0, b"k".to_vec(), b"hello".to_vec())
        .await
        .unwrap();
    assert_eq!(off, 0);
    let recs = driver.fetch("smoke", 0, 0, 10).await.unwrap();
    assert_eq!(recs, vec![(0, b"hello".to_vec())]);

    let prod = run_log_produce(
        driver.clone(),
        "bench-prod",
        3,
        2,
        1024,
        Duration::from_millis(20),
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert!(prod.ops > 0);
    assert_eq!(prod.errors, 0);

    let cons = run_log_consume(
        driver.clone(),
        "bench-cons",
        3,
        1000,
        1024,
        Duration::from_millis(20),
        Duration::from_millis(500),
    )
    .await
    .unwrap();
    assert!(cons.produced > 0);
    assert!(cons.consumed > 0);
    assert_eq!(cons.produce_errors, 0);
    assert!(cons.errors_by_kind.is_empty());
    let state = observed.lock().unwrap();
    let sockets = &state.producer_sockets["bench-cons"];
    assert!(sockets.len() <= 64);
    assert!(sockets.values().any(|&requests| requests > 1));

    handle.abort();
}

#[derive(Clone)]
struct FailingKv(&'static str);

impl KvDriver for FailingKv {
    fn endpoints(&self) -> &[String] {
        &[]
    }

    async fn put(&self, _: u64, _: u64, _: Vec<u8>, _: Vec<u8>) -> Result<(), String> {
        Err(self.0.to_string())
    }

    async fn get(&self, _: u64, _: u64, _: Vec<u8>) -> Result<Option<Vec<u8>>, String> {
        Err(self.0.to_string())
    }

    async fn leader_endpoint(&self) -> Result<String, String> {
        Err(self.0.to_string())
    }

    async fn put_endpoint(
        &self,
        _: &str,
        _: u64,
        _: u64,
        _: Vec<u8>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<(), String> {
        Err(self.0.to_string())
    }
}

#[tokio::test]
async fn recovery_probe_completes_fast_when_another_surviving_endpoint_hangs() {
    let shared = Arc::new(Mutex::new(BTreeMap::new()));
    let mut addrs = Vec::new();
    let mut handles = Vec::new();
    for (id, delay) in [
        (1, Duration::ZERO),
        (2, Duration::from_secs(5)),
        (3, Duration::from_millis(20)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        let svc = FakeEtcd {
            store: Arc::clone(&shared),
            member_id: id,
            leader_id: 1,
            put_delay: delay,
        };
        handles.push(tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(KvServer::new(svc.clone()))
                .add_service(MaintenanceServer::new(svc))
                .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
                .await;
        }));
    }
    let driver = EtcdDriver::connect(addrs).unwrap();
    let rec = run_recovery(driver, 1, 1, 64, "true {endpoint}", "true {endpoint}")
        .await
        .unwrap();
    assert!(
        rec.recovery_ms.max < 500.0,
        "concurrent probe should not block on hanging peer: {:?}",
        rec.recovery_ms
    );
    for h in handles {
        h.abort();
    }
}

#[tokio::test]
async fn errors_by_kind_records_grpc_timeout_and_driver_kinds() {
    assert_eq!(
        grpc_error_kind(&Status::unavailable("down")),
        "grpc:Unavailable"
    );
    assert_eq!(
        grpc_error_kind(&Status::deadline_exceeded("slow")),
        "timeout"
    );
    assert_eq!(
        grpc_error_kind(&Status::cancelled("Timeout expired")),
        "timeout"
    );
    let res = run_kv_write(
        FailingKv("strata:NotLeader"),
        2,
        16,
        Duration::from_millis(5),
        Duration::from_millis(30),
    )
    .await;
    assert!(res.errors > 0);
    assert_eq!(
        res.errors_by_kind.get("strata:NotLeader"),
        Some(&res.errors)
    );
}
