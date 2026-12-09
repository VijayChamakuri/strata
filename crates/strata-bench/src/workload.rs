use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use strata_core::SplitMix64;
use tokio::process::Command;
use tokio::sync::Mutex;

use crate::report::{LatencyMs, RecoveryMs, new_histogram};

const KEYSPACE: u64 = 10_000;
const READ_KEYSPACE: u64 = 1_000;
const PROBE_TIMEOUT: Duration = Duration::from_millis(200);

pub trait KvDriver: Clone + Send + Sync + 'static {
    fn endpoints(&self) -> &[String];

    fn put(
        &self,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> impl Future<Output = Result<(), String>> + Send;

    fn get(
        &self,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, String>> + Send;

    fn leader_endpoint(&self) -> impl Future<Output = Result<String, String>> + Send;

    fn put_endpoint(
        &self,
        endpoint: &str,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        timeout: Duration,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

pub trait LogDriver: Clone + Send + Sync + 'static {
    fn create_topic(
        &self,
        topic: &str,
        partitions: u32,
    ) -> impl Future<Output = Result<(), String>> + Send;

    fn produce(
        &self,
        topic: &str,
        partition: u32,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> impl Future<Output = Result<u64, String>> + Send;

    fn fetch(
        &self,
        topic: &str,
        partition: u32,
        offset: u64,
        max: u32,
    ) -> impl Future<Output = Result<Vec<(u64, Vec<u8>)>, String>> + Send;
}

#[derive(Debug, Clone, Serialize)]
pub struct ThroughputResult {
    pub ops: u64,
    pub errors: u64,
    pub errors_by_kind: BTreeMap<String, u64>,
    pub ops_per_s: f64,
    pub latency_ms: LatencyMs,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConsumeResult {
    pub target_rate_per_s: u64,
    pub produced: u64,
    pub consumed: u64,
    pub produce_errors: u64,
    pub consume_errors: u64,
    pub errors_by_kind: BTreeMap<String, u64>,
    pub records_per_s: f64,
    pub latency_ms: LatencyMs,
}

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryResult {
    pub kills: u64,
    pub background_ops: u64,
    pub background_errors: u64,
    pub errors_by_kind: BTreeMap<String, u64>,
    pub recovery_ms: RecoveryMs,
}

pub async fn run_kv_write<D: KvDriver>(
    driver: D,
    clients: usize,
    value_bytes: usize,
    warmup: Duration,
    measure: Duration,
) -> ThroughputResult {
    let start = Instant::now();
    let end = warmup + measure;
    let mut tasks = Vec::with_capacity(clients);
    for worker in 0..clients {
        let driver = driver.clone();
        tasks.push(tokio::spawn(async move {
            let mut rng = SplitMix64::new(0x57A7_A000 + worker as u64);
            let mut hist = new_histogram();
            let mut ops = 0u64;
            let mut errors = 0u64;
            let mut error_kinds = BTreeMap::new();
            let mut op_id = 0u64;
            let client_id = worker as u64 + 1;
            let value = vec![b'v'; value_bytes];
            while start.elapsed() < end {
                op_id += 1;
                let key = format!("k{:08}", rng.below(KEYSPACE)).into_bytes();
                let t0 = Instant::now();
                let res = driver.put(client_id, op_id, key, value.clone()).await;
                let elapsed = start.elapsed();
                if elapsed >= warmup && elapsed < end {
                    match res {
                        Ok(()) => {
                            let us = (t0.elapsed().as_micros() as u64).clamp(1, 60_000_000);
                            let _ = hist.record(us);
                            ops += 1;
                        }
                        Err(kind) => {
                            errors += 1;
                            *error_kinds.entry(kind).or_insert(0) += 1;
                        }
                    }
                }
            }
            (hist, ops, errors, error_kinds)
        }));
    }
    merge_throughput(tasks, measure).await
}

pub async fn run_kv_read<D: KvDriver>(
    driver: D,
    clients: usize,
    value_bytes: usize,
    warmup: Duration,
    measure: Duration,
) -> Result<ThroughputResult, String> {
    let value = vec![b'r'; value_bytes];
    for k in 0..READ_KEYSPACE {
        let key = format!("rk{:06}", k).into_bytes();
        driver.put(9_000_000, k + 1, key, value.clone()).await?;
    }
    let start = Instant::now();
    let end = warmup + measure;
    let mut tasks = Vec::with_capacity(clients);
    for worker in 0..clients {
        let driver = driver.clone();
        tasks.push(tokio::spawn(async move {
            let mut rng = SplitMix64::new(0x57A7_B000 + worker as u64);
            let mut hist = new_histogram();
            let mut ops = 0u64;
            let mut errors = 0u64;
            let mut error_kinds = BTreeMap::new();
            let mut op_id = 0u64;
            let client_id = worker as u64 + 1;
            while start.elapsed() < end {
                op_id += 1;
                let key = format!("rk{:06}", rng.below(READ_KEYSPACE)).into_bytes();
                let t0 = Instant::now();
                let res = driver.get(client_id, op_id, key).await;
                let elapsed = start.elapsed();
                if elapsed >= warmup && elapsed < end {
                    match res {
                        Ok(Some(_)) => {
                            let us = (t0.elapsed().as_micros() as u64).clamp(1, 60_000_000);
                            let _ = hist.record(us);
                            ops += 1;
                        }
                        Ok(None) => {
                            errors += 1;
                            *error_kinds.entry("kv:not_found".to_string()).or_insert(0) += 1;
                        }
                        Err(kind) => {
                            errors += 1;
                            *error_kinds.entry(kind).or_insert(0) += 1;
                        }
                    }
                }
            }
            (hist, ops, errors, error_kinds)
        }));
    }
    Ok(merge_throughput(tasks, measure).await)
}

pub async fn run_log_produce<D: LogDriver>(
    driver: D,
    topic: &str,
    partitions: u32,
    producers: usize,
    value_bytes: usize,
    warmup: Duration,
    measure: Duration,
) -> Result<ThroughputResult, String> {
    driver.create_topic(topic, partitions).await?;
    let start = Instant::now();
    let end = warmup + measure;
    let mut tasks = Vec::with_capacity(producers);
    for worker in 0..producers {
        let driver = driver.clone();
        let topic = topic.to_string();
        tasks.push(tokio::spawn(async move {
            let mut hist = new_histogram();
            let mut ops = 0u64;
            let mut errors = 0u64;
            let mut error_kinds = BTreeMap::new();
            let mut seq = 0u64;
            let key = (worker as u64).to_le_bytes().to_vec();
            let value = vec![b'p'; value_bytes];
            while start.elapsed() < end {
                let partition = ((worker as u64 + seq) % u64::from(partitions)) as u32;
                seq += 1;
                let t0 = Instant::now();
                let res = driver
                    .produce(&topic, partition, key.clone(), value.clone())
                    .await;
                let elapsed = start.elapsed();
                if elapsed >= warmup && elapsed < end {
                    match res {
                        Ok(_) => {
                            let us = (t0.elapsed().as_micros() as u64).clamp(1, 60_000_000);
                            let _ = hist.record(us);
                            ops += 1;
                        }
                        Err(kind) => {
                            errors += 1;
                            *error_kinds.entry(kind).or_insert(0) += 1;
                        }
                    }
                }
            }
            (hist, ops, errors, error_kinds)
        }));
    }
    Ok(merge_throughput(tasks, measure).await)
}

pub async fn run_log_consume<D: LogDriver>(
    driver: D,
    topic: &str,
    partitions: u32,
    rate_per_s: u64,
    value_bytes: usize,
    warmup: Duration,
    measure: Duration,
) -> Result<ConsumeResult, String> {
    driver.create_topic(topic, partitions).await?;
    let value_len = value_bytes.max(8);
    let start = Instant::now();
    let end = warmup + measure;
    let inflight: Arc<Mutex<HashMap<u64, (Instant, bool)>>> = Arc::new(Mutex::new(HashMap::new()));
    let done = Arc::new(AtomicBool::new(false));
    let produced = Arc::new(AtomicU64::new(0));
    let produce_errors = Arc::new(AtomicU64::new(0));
    let produce_error_kinds: Arc<Mutex<BTreeMap<String, u64>>> =
        Arc::new(Mutex::new(BTreeMap::new()));

    let mut consumers = Vec::with_capacity(partitions as usize);
    for partition in 0..partitions {
        let driver = driver.clone();
        let topic = topic.to_string();
        let inflight = Arc::clone(&inflight);
        let done = Arc::clone(&done);
        consumers.push(tokio::spawn(async move {
            let mut offset = 0u64;
            let mut hist = new_histogram();
            let mut consumed = 0u64;
            let mut errors = 0u64;
            let mut error_kinds = BTreeMap::new();
            let mut drain_deadline: Option<Instant> = None;
            loop {
                match driver.fetch(&topic, partition, offset, 128).await {
                    Ok(records) if !records.is_empty() => {
                        let now = Instant::now();
                        for (rec_offset, value) in records {
                            offset = rec_offset + 1;
                            if value.len() >= 8 {
                                let seq = u64::from_le_bytes(value[..8].try_into().unwrap());
                                if let Some((sent_at, measured)) =
                                    inflight.lock().await.remove(&seq)
                                    && measured
                                {
                                    let us = (now.saturating_duration_since(sent_at).as_micros()
                                        as u64)
                                        .clamp(1, 60_000_000);
                                    let _ = hist.record(us);
                                    consumed += 1;
                                }
                            }
                        }
                    }
                    Ok(_) => {
                        if done.load(Ordering::Acquire) {
                            let dl = drain_deadline
                                .get_or_insert_with(|| Instant::now() + Duration::from_secs(2));
                            if Instant::now() >= *dl || inflight.lock().await.is_empty() {
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(kind) => {
                        errors += 1;
                        *error_kinds.entry(format!("consume:{kind}")).or_insert(0) += 1;
                        if done.load(Ordering::Acquire) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
            (hist, consumed, errors, error_kinds)
        }));
    }

    let rate = rate_per_s.max(1);
    let interval_ns = 1_000_000_000u64 / rate;
    let max_in_flight = Arc::new(tokio::sync::Semaphore::new(64));
    let mut seq = 0u64;
    let mut producer_handles = Vec::new();
    while start.elapsed() < end {
        let target = Duration::from_nanos(seq.saturating_mul(interval_ns));
        if let Some(wait) = target.checked_sub(start.elapsed()) {
            tokio::time::sleep(wait).await;
        }
        if start.elapsed() >= end {
            break;
        }
        let Ok(permit) = Arc::clone(&max_in_flight).acquire_owned().await else {
            break;
        };
        seq += 1;
        let my_seq = seq;
        let partition = (my_seq % u64::from(partitions)) as u32;
        let measured = start.elapsed() >= warmup;
        let sent_at = Instant::now();
        inflight.lock().await.insert(my_seq, (sent_at, measured));
        let driver = driver.clone();
        let topic = topic.to_string();
        let produced = Arc::clone(&produced);
        let produce_errors = Arc::clone(&produce_errors);
        let produce_error_kinds = Arc::clone(&produce_error_kinds);
        let inflight = Arc::clone(&inflight);
        producer_handles.push(tokio::spawn(async move {
            let _permit = permit;
            let mut payload = vec![b'c'; value_len];
            payload[..8].copy_from_slice(&my_seq.to_le_bytes());
            let key = my_seq.to_le_bytes().to_vec();
            match driver.produce(&topic, partition, key, payload).await {
                Ok(_) => {
                    if measured {
                        produced.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Err(kind) => {
                    inflight.lock().await.remove(&my_seq);
                    if measured {
                        produce_errors.fetch_add(1, Ordering::Relaxed);
                        *produce_error_kinds
                            .lock()
                            .await
                            .entry(format!("produce:{kind}"))
                            .or_insert(0) += 1;
                    }
                }
            }
        }));
        if producer_handles.len() >= 1024 {
            for handle in producer_handles.drain(..512) {
                let _ = handle.await;
            }
        }
    }
    for handle in producer_handles {
        let _ = handle.await;
    }
    done.store(true, Ordering::Release);

    let mut total_hist = new_histogram();
    let mut total_consumed = 0u64;
    let mut total_consume_errors = 0u64;
    let mut errors_by_kind = produce_error_kinds.lock().await.clone();
    for task in consumers {
        let (hist, consumed, errors, kinds) = task.await.map_err(|e| e.to_string())?;
        let _ = total_hist.add(&hist);
        total_consumed += consumed;
        total_consume_errors += errors;
        for (kind, count) in kinds {
            *errors_by_kind.entry(kind).or_insert(0) += count;
        }
    }
    let measure_secs = measure.as_secs_f64().max(1e-6);
    Ok(ConsumeResult {
        target_rate_per_s: rate,
        produced: produced.load(Ordering::Relaxed),
        consumed: total_consumed,
        produce_errors: produce_errors.load(Ordering::Relaxed),
        consume_errors: total_consume_errors,
        errors_by_kind,
        records_per_s: total_consumed as f64 / measure_secs,
        latency_ms: LatencyMs::from_histogram(&total_hist),
    })
}

pub async fn run_recovery<D: KvDriver>(
    driver: D,
    kills: u64,
    clients: usize,
    value_bytes: usize,
    kill_cmd: &str,
    restart_cmd: &str,
) -> Result<RecoveryResult, String> {
    let stop = Arc::new(AtomicBool::new(false));
    let mut bg = Vec::with_capacity(clients);
    for worker in 0..clients {
        let driver = driver.clone();
        let stop = Arc::clone(&stop);
        bg.push(tokio::spawn(async move {
            let mut rng = SplitMix64::new(0x57A7_C000 + worker as u64);
            let mut ops = 0u64;
            let mut errors = 0u64;
            let mut error_kinds = BTreeMap::new();
            let mut op_id = 0u64;
            let client_id = worker as u64 + 1;
            let value = vec![b'k'; value_bytes];
            while !stop.load(Ordering::Relaxed) {
                op_id += 1;
                let key = format!("rec{:06}", rng.below(KEYSPACE)).into_bytes();
                match driver.put(client_id, op_id, key, value.clone()).await {
                    Ok(()) => ops += 1,
                    Err(kind) => {
                        errors += 1;
                        *error_kinds.entry(kind).or_insert(0) += 1;
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            (ops, errors, error_kinds)
        }));
    }

    let mut samples = Vec::with_capacity(kills as usize);
    for round in 1..=kills {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let leader = wait_for_leader(&driver, Duration::from_secs(30)).await?;
        let killed_at = Instant::now();
        run_hook(kill_cmd, &leader).await?;
        let recovered_at = wait_for_first_write(&driver, &leader, round, value_bytes).await?;
        let ms = (recovered_at - killed_at).as_secs_f64() * 1000.0;
        samples.push(ms);
        run_hook(restart_cmd, &leader).await?;
    }

    stop.store(true, Ordering::Relaxed);
    let mut bg_ops = 0u64;
    let mut bg_errors = 0u64;
    let mut errors_by_kind = BTreeMap::new();
    for handle in bg {
        let (ops, errors, kinds) = handle.await.map_err(|e| e.to_string())?;
        bg_ops += ops;
        bg_errors += errors;
        for (kind, count) in kinds {
            *errors_by_kind.entry(kind).or_insert(0) += count;
        }
    }

    Ok(RecoveryResult {
        kills,
        background_ops: bg_ops,
        background_errors: bg_errors,
        errors_by_kind,
        recovery_ms: RecoveryMs::from_samples(samples),
    })
}

async fn wait_for_leader<D: KvDriver>(driver: &D, limit: Duration) -> Result<String, String> {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if let Ok(ep) = driver.leader_endpoint().await {
            return Ok(ep);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("timed out waiting for leader".to_string())
}

async fn wait_for_first_write<D: KvDriver>(
    driver: &D,
    killed: &str,
    round: u64,
    value_bytes: usize,
) -> Result<Instant, String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let targets: Vec<String> = driver
        .endpoints()
        .iter()
        .filter(|ep| ep.as_str() != killed)
        .cloned()
        .collect();
    if targets.is_empty() {
        return Err("no surviving endpoints to probe".to_string());
    }
    let value = vec![b'w'; value_bytes];
    let mut attempt = 0u64;
    while Instant::now() < deadline {
        attempt += 1;
        let key = format!("probe-{round}").into_bytes();
        let mut set = tokio::task::JoinSet::new();
        for (idx, ep) in targets.iter().enumerate() {
            let driver = driver.clone();
            let ep = ep.clone();
            let key = key.clone();
            let value = value.clone();
            let op_id = round * 100_000 + attempt * 10 + idx as u64;
            set.spawn(async move {
                driver
                    .put_endpoint(&ep, 8_000_000, op_id, key, value, PROBE_TIMEOUT)
                    .await
            });
        }
        while let Some(res) = set.join_next().await {
            if matches!(res, Ok(Ok(()))) {
                set.abort_all();
                return Ok(Instant::now());
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Err(format!("timed out waiting for recovery on round {round}"))
}

async fn run_hook(template: &str, endpoint: &str) -> Result<(), String> {
    let cmd = template.replace("{endpoint}", endpoint);
    let status = Command::new("sh")
        .arg("-c")
        .arg(&cmd)
        .status()
        .await
        .map_err(|e| format!("failed to run hook `{cmd}`: {e}"))?;
    if !status.success() {
        return Err(format!("hook `{cmd}` exited with {status}"));
    }
    Ok(())
}

type WorkerOutput = (
    hdrhistogram::Histogram<u64>,
    u64,
    u64,
    BTreeMap<String, u64>,
);

async fn merge_throughput(
    tasks: Vec<tokio::task::JoinHandle<WorkerOutput>>,
    measure: Duration,
) -> ThroughputResult {
    let mut total_hist = new_histogram();
    let mut total_ops = 0u64;
    let mut total_errors = 0u64;
    let mut errors_by_kind = BTreeMap::new();
    for task in tasks {
        if let Ok((hist, ops, errors, kinds)) = task.await {
            let _ = total_hist.add(&hist);
            total_ops += ops;
            total_errors += errors;
            for (kind, count) in kinds {
                *errors_by_kind.entry(kind).or_insert(0) += count;
            }
        }
    }
    let measure_secs = measure.as_secs_f64().max(1e-6);
    ThroughputResult {
        ops: total_ops,
        errors: total_errors,
        errors_by_kind,
        ops_per_s: total_ops as f64 / measure_secs,
        latency_ms: LatencyMs::from_histogram(&total_hist),
    }
}
