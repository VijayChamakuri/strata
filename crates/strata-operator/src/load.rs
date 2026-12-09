use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::json;
use strata_check::{Kind, Operation, Outcome};
use strata_core::SplitMix64;
use strata_proto::v1::cluster_client::ClusterClient;
use strata_proto::v1::{GetRequest, PutRequest, StatusRequest};
use strata_server::cluster_client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::{Channel, Endpoint};

use crate::resources::pod_client_addr;

const CONTROL_ADDR: &str = "127.0.0.1:8080";

pub struct LoadConfig {
    pub service: String,
    pub cluster: String,
    pub namespace: String,
    pub prefix: String,
    pub clients: u64,
    pub retry_ms: u64,
    pub keys: usize,
    pub sleep_ms: u64,
    pub duration_secs: Option<u64>,
    pub allow_failed_writes: bool,
}

struct Shared {
    service: String,
    keys: Vec<String>,
    retry: Duration,
    sleep: Duration,
    running: AtomicBool,
    seq: AtomicU64,
    history: Mutex<Vec<Operation>>,
    failed_writes: AtomicU64,
    leader_elections: AtomicU64,
    leaders_by_term: Mutex<BTreeMap<u64, BTreeSet<u64>>>,
    pending_faults: Mutex<Vec<Instant>>,
    recovery_ms: Mutex<Vec<f64>>,
}

impl Shared {
    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::SeqCst)
    }

    fn note_fault(&self, at: Instant) {
        self.pending_faults.lock().unwrap().push(at);
    }

    fn note_commit(&self, started: Instant, finished: Instant) {
        let mut pending = self.pending_faults.lock().unwrap();
        if pending.is_empty() {
            return;
        }
        let mut samples = self.recovery_ms.lock().unwrap();
        pending.retain(|&fault_at| {
            if started >= fault_at || finished > fault_at + Duration::from_millis(50) {
                samples.push(finished.saturating_duration_since(fault_at).as_secs_f64() * 1000.0);
                false
            } else {
                true
            }
        });
    }
}

async fn connect_fresh(addr: &str) -> Result<ClusterClient<Channel>, ()> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .map_err(|_| ())?
        .connect_timeout(Duration::from_millis(300))
        .timeout(Duration::from_millis(500));
    let channel = tokio::time::timeout(Duration::from_millis(500), endpoint.connect())
        .await
        .map_err(|_| ())?
        .map_err(|_| ())?;
    Ok(ClusterClient::new(channel))
}

async fn run_client(id: u64, shared: Arc<Shared>) {
    let mut rng = SplitMix64::new(id);
    let mut op_id = 0u64;
    let mut conn: Option<ClusterClient<Channel>> = None;
    while shared.running.load(Ordering::SeqCst) {
        op_id += 1;
        let key = shared.keys[rng.below(shared.keys.len() as u64) as usize].clone();
        let is_put = rng.below(10) < 6;
        let value = format!("{id}.{op_id}").into_bytes();
        let call = shared.next_seq();
        let started = Instant::now();
        let deadline = started + shared.retry;
        let mut maybe_applied = false;
        let mut done: Option<Option<Vec<u8>>> = None;

        while Instant::now() < deadline {
            if conn.is_none() {
                conn = connect_fresh(&shared.service).await.ok();
            }
            let Some(client) = conn.as_mut() else {
                tokio::time::sleep(Duration::from_millis(15)).await;
                continue;
            };
            if is_put {
                let req = PutRequest {
                    client_id: id,
                    op_id,
                    key: key.as_bytes().to_vec(),
                    value: value.clone(),
                };
                match tokio::time::timeout(Duration::from_millis(500), client.put(req)).await {
                    Ok(Ok(resp)) if resp.get_ref().ok => {
                        shared.note_commit(started, Instant::now());
                        done = Some(None);
                        break;
                    }
                    Ok(Ok(_)) => conn = None,
                    Ok(Err(_)) | Err(_) => {
                        maybe_applied = true;
                        conn = None;
                    }
                }
            } else {
                let req = GetRequest {
                    client_id: 0,
                    op_id: 0,
                    key: key.as_bytes().to_vec(),
                };
                match tokio::time::timeout(Duration::from_millis(500), client.get(req)).await {
                    Ok(Ok(resp)) => {
                        let r = resp.into_inner();
                        if r.ok {
                            done = Some(r.found.then_some(r.value));
                            break;
                        }
                        conn = None;
                    }
                    Ok(Err(_)) | Err(_) => conn = None,
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let ret = done.is_some().then(|| shared.next_seq());
        if is_put {
            if ret.is_none() {
                shared.failed_writes.fetch_add(1, Ordering::SeqCst);
            }
            if ret.is_some() || maybe_applied {
                shared.history.lock().unwrap().push(Operation {
                    client: id,
                    call,
                    ret,
                    key: key.into_bytes(),
                    kind: Kind::Put(value),
                });
            }
        } else if let Some(val) = done {
            shared.history.lock().unwrap().push(Operation {
                client: id,
                call,
                ret,
                key: key.into_bytes(),
                kind: Kind::Get(val),
            });
        }
        if !shared.sleep.is_zero() {
            tokio::time::sleep(shared.sleep).await;
        }
    }
}

async fn monitor_cluster(cluster: String, namespace: String, shared: Arc<Shared>) {
    let mut last_leader: Option<(u64, u64)> = None;
    let mut up = BTreeMap::<usize, bool>::new();
    while shared.running.load(Ordering::SeqCst) {
        let mut seen_leader: Option<(u64, u64)> = None;
        for ord in 0..5 {
            let addr = pod_client_addr(&cluster, &namespace, ord);
            let client = cluster_client(&addr).ok();
            let ok = match client {
                Some(mut client) => tokio::time::timeout(
                    Duration::from_millis(200),
                    client.status(StatusRequest {}),
                )
                .await
                .ok()
                .and_then(Result::ok)
                .map(|r| r.into_inner()),
                None => None,
            };
            let was_up = up.get(&ord).copied().unwrap_or(false);
            if let Some(st) = ok {
                up.insert(ord, true);
                if st.leader {
                    shared
                        .leaders_by_term
                        .lock()
                        .unwrap()
                        .entry(st.term)
                        .or_default()
                        .insert(st.node_id);
                    if seen_leader.is_none_or(|(t, _)| st.term > t) {
                        seen_leader = Some((st.term, st.node_id));
                    }
                }
            } else {
                if was_up {
                    shared.note_fault(Instant::now());
                }
                up.insert(ord, false);
            }
        }
        if let Some(current) = seen_leader {
            if let Some(prev) = last_leader
                && current != prev
            {
                shared.leader_elections.fetch_add(1, Ordering::SeqCst);
            }
            last_leader = Some(current);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn final_reads(shared: &Shared) -> Result<BTreeMap<String, Option<Vec<u8>>>, Box<dyn Error>> {
    let mut reads = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut conn: Option<ClusterClient<Channel>> = None;
    for key in &shared.keys {
        loop {
            if Instant::now() >= deadline {
                return Err(format!("timed out on final read for key {key}").into());
            }
            if conn.is_none() {
                conn = connect_fresh(&shared.service).await.ok();
            }
            let Some(client) = conn.as_mut() else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            let call = shared.next_seq();
            let req = GetRequest {
                client_id: 0,
                op_id: 0,
                key: key.as_bytes().to_vec(),
            };
            match tokio::time::timeout(Duration::from_millis(500), client.get(req)).await {
                Ok(Ok(resp)) => {
                    let r = resp.into_inner();
                    if r.ok {
                        let val = r.found.then_some(r.value);
                        let ret = shared.next_seq();
                        shared.history.lock().unwrap().push(Operation {
                            client: 0,
                            call,
                            ret: Some(ret),
                            key: key.as_bytes().to_vec(),
                            kind: Kind::Get(val.clone()),
                        });
                        reads.insert(key.clone(), val);
                        break;
                    }
                    conn = None;
                }
                Ok(Err(_)) | Err(_) => conn = None,
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    Ok(reads)
}

fn lost_acknowledged_writes(
    history: &[Operation],
    finals: &BTreeMap<String, Option<Vec<u8>>>,
) -> usize {
    finals
        .iter()
        .filter(|(key, value)| {
            let puts: Vec<&Operation> = history
                .iter()
                .filter(|op| op.key == key.as_bytes() && matches!(op.kind, Kind::Put(_)))
                .collect();
            let Some(last) = puts
                .iter()
                .filter(|op| op.ret.is_some())
                .max_by_key(|op| op.ret)
            else {
                return false;
            };
            let writer = puts
                .iter()
                .find(|op| matches!((&op.kind, value.as_ref()), (Kind::Put(v), Some(f)) if v == f));
            writer.is_none_or(|w| w.ret.is_some_and(|ret| ret < last.call))
        })
        .count()
}

fn rank(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    Some(sorted[((p * sorted.len() as f64).ceil() as usize).max(1) - 1])
}

async fn control_loop(listener: TcpListener, shared: Arc<Shared>) {
    while shared.running.load(Ordering::SeqCst) {
        let Ok((mut stream, _)) = listener.accept().await else {
            break;
        };
        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).await.unwrap_or(0);
        let cmd = std::str::from_utf8(&buf[..n]).unwrap_or("").trim();
        match cmd {
            "stop" => {
                shared.running.store(false, Ordering::SeqCst);
                let _ = stream.write_all(b"ok\n").await;
                break;
            }
            "fault" => {
                shared.note_fault(Instant::now());
                let _ = stream.write_all(b"ok\n").await;
            }
            _ => {
                let _ = stream.write_all(b"unknown\n").await;
            }
        }
    }
}

pub async fn run_load(config: LoadConfig) -> Result<(), Box<dyn Error>> {
    let keys: Vec<String> = (0..config.keys)
        .map(|i| format!("{}-k{i:02}", config.prefix))
        .collect();
    let client_base = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| (d.as_micros() as u64).saturating_mul(100));
    let shared = Arc::new(Shared {
        service: config.service,
        keys,
        retry: Duration::from_millis(config.retry_ms),
        sleep: Duration::from_millis(config.sleep_ms),
        running: AtomicBool::new(true),
        seq: AtomicU64::new(1),
        history: Mutex::default(),
        failed_writes: AtomicU64::new(0),
        leader_elections: AtomicU64::new(0),
        leaders_by_term: Mutex::default(),
        pending_faults: Mutex::default(),
        recovery_ms: Mutex::default(),
    });

    let listener = TcpListener::bind(CONTROL_ADDR).await?;
    let control = tokio::spawn(control_loop(listener, shared.clone()));
    let monitor = tokio::spawn(monitor_cluster(
        config.cluster,
        config.namespace,
        shared.clone(),
    ));
    let mut clients = Vec::new();
    for id in 1..=config.clients {
        clients.push(tokio::spawn(run_client(client_base + id, shared.clone())));
    }

    if let Some(secs) = config.duration_secs {
        let end = Instant::now() + Duration::from_secs(secs);
        while shared.running.load(Ordering::SeqCst) && Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        shared.running.store(false, Ordering::SeqCst);
    } else {
        let _ = control.await;
    }

    for client in clients {
        client.await?;
    }
    monitor.await?;

    let finals = final_reads(&shared).await?;
    let history = shared.history.lock().unwrap();
    let outcome = strata_check::check(&history, 100_000_000);
    let lost = lost_acknowledged_writes(&history, &finals);
    let completed = history.iter().filter(|op| op.ret.is_some()).count();
    let indeterminate = history.len() - completed;
    let failed_writes = shared.failed_writes.load(Ordering::SeqCst);
    let leader_elections = shared.leader_elections.load(Ordering::SeqCst);
    let split_terms = shared
        .leaders_by_term
        .lock()
        .unwrap()
        .values()
        .filter(|set| set.len() > 1)
        .count();
    let samples = shared.recovery_ms.lock().unwrap().clone();
    let mut sorted = samples.clone();
    sorted.sort_by(f64::total_cmp);

    let report = json!({
        "ops_completed": completed,
        "ops_indeterminate": indeterminate,
        "failed_writes": failed_writes,
        "linearizability": format!("{outcome:?}"),
        "lost_acknowledged_writes": lost,
        "terms_with_two_leaders": split_terms,
        "leader_elections": leader_elections,
        "recovery_ms": {
            "min": rank(&sorted, 0.0),
            "median": rank(&sorted, 0.5),
            "max": rank(&sorted, 1.0),
            "samples": samples,
        }
    });
    println!("{report}");

    if outcome != Outcome::Ok
        || lost > 0
        || split_terms > 0
        || (!config.allow_failed_writes && failed_writes > 0)
    {
        return Err("load check failed".into());
    }
    Ok(())
}

pub async fn send_control(command: &str) -> Result<(), Box<dyn Error>> {
    let mut stream = TcpStream::connect(CONTROL_ADDR).await?;
    stream.write_all(format!("{command}\n").as_bytes()).await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    if reply.trim() != "ok" {
        return Err(format!("unexpected control reply: {reply:?}").into());
    }
    Ok(())
}

pub async fn leader_pod(cluster: &str, namespace: &str) -> Result<String, Box<dyn Error>> {
    let mut best: Option<(u64, String)> = None;
    for ord in 0..5 {
        let addr = pod_client_addr(cluster, namespace, ord);
        let Ok(mut client) = cluster_client(&addr) else {
            continue;
        };
        let Ok(Ok(resp)) =
            tokio::time::timeout(Duration::from_millis(300), client.status(StatusRequest {})).await
        else {
            continue;
        };
        let st = resp.into_inner();
        if st.leader && best.as_ref().is_none_or(|(t, _)| st.term > *t) {
            best = Some((st.term, format!("{cluster}-{ord}")));
        }
    }
    best.map(|(_, name)| name)
        .ok_or_else(|| "no leader found".into())
}

pub async fn pod_id(addr: &str) -> Result<u64, Box<dyn Error>> {
    let mut client = cluster_client(addr)?;
    let resp = tokio::time::timeout(Duration::from_millis(500), client.status(StatusRequest {}))
        .await??
        .into_inner();
    Ok(resp.node_id)
}
