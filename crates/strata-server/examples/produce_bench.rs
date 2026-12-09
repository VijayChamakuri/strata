mod common;

use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{CLIENT_ADDRS, cpu, output, spawn, strata_binary};
use serde_json::json;
use strata_core::NodeId;
use strata_proto::v1::{CreateTopic, Produce, StatusRequest};
use strata_server::{broker_client, cluster_client};

const PRODUCERS: u64 = 32;
const RECORD_BYTES: usize = 1024;
const PARTITIONS: u32 = 3;
const WARMUP: Duration = Duration::from_secs(5);
const MEASURE: Duration = Duration::from_secs(30);

async fn find_leader() -> NodeId {
    loop {
        for (i, addr) in CLIENT_ADDRS.iter().enumerate() {
            let Ok(mut client) = cluster_client(addr) else {
                continue;
            };
            if client
                .status(StatusRequest {})
                .await
                .is_ok_and(|s| s.into_inner().leader)
            {
                return i as NodeId + 1;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn producer(id: u64, mut leader: NodeId, start: Instant) -> Vec<(Duration, u64)> {
    let mut clients: Vec<_> = CLIENT_ADDRS
        .iter()
        .map(|addr| broker_client(addr).expect("valid address"))
        .collect();
    let mut samples = Vec::new();
    while start.elapsed() < WARMUP + MEASURE {
        let request = Produce {
            topic: "bench".to_string(),
            partition: None,
            key: id.to_le_bytes().to_vec(),
            values: vec![vec![b'x'; RECORD_BYTES]],
        };
        let sent = Instant::now();
        match clients[leader as usize - 1].produce(request).await {
            Ok(reply) if reply.get_ref().ok && reply.get_ref().error.is_empty() => {
                samples.push((start.elapsed(), sent.elapsed().as_micros() as u64));
            }
            Ok(reply) if reply.get_ref().leader_hint != 0 => leader = reply.get_ref().leader_hint,
            _ => leader = leader % 3 + 1,
        }
    }
    samples
}

fn rank(sorted: &[u64], p: f64) -> f64 {
    sorted[((p * sorted.len() as f64).ceil() as usize).max(1) - 1] as f64 / 1000.0
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let (mut group_commit, mut out) = (None, None);
    for pair in command[1..].chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--group-commit" if value == "on" || value == "off" => group_commit = Some(value),
            "--out" => out = Some(value.clone()),
            other => return Err(format!("unknown flag or value {other} {value}").into()),
        }
    }
    let (Some(group_commit), Some(out)) = (group_commit, out) else {
        return Err("usage: produce_bench --group-commit on|off --out PATH".into());
    };
    let sha = output("git", &["rev-parse", "HEAD"])?;
    let dirty = !output("git", &["status", "--porcelain"])?.is_empty();
    let binary = strata_binary()?;
    let dir = tempfile::tempdir()?;
    let mut children = Vec::new();
    for id in 1..=3 {
        children.push(spawn(&binary, dir.path(), id, group_commit)?);
    }
    let mut leader = find_leader().await;
    loop {
        let create = CreateTopic {
            name: "bench".to_string(),
            partitions: PARTITIONS,
            compact: false,
        };
        let reply = broker_client(CLIENT_ADDRS[leader as usize - 1])?
            .create_topic(create)
            .await;
        if reply.is_ok_and(|r| r.get_ref().ok) {
            break;
        }
        leader = find_leader().await;
    }

    let start = Instant::now();
    let tasks: Vec<_> = (1..=PRODUCERS)
        .map(|id| tokio::spawn(producer(id, leader, start)))
        .collect();
    let mut latencies_us = Vec::new();
    for task in tasks {
        let samples = task.await?;
        latencies_us.extend(
            samples
                .into_iter()
                .filter(|(at, _)| *at >= WARMUP && *at < WARMUP + MEASURE)
                .map(|(_, latency)| latency),
        );
    }
    for child in &mut children {
        child.kill()?;
        child.wait()?;
    }

    let mut sorted = latencies_us.clone();
    sorted.sort_unstable();
    let writes_per_s = sorted.len() as f64 / MEASURE.as_secs_f64();
    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "cpu": cpu(),
        "label": "Mac development check",
        "config": {
            "group_commit": group_commit,
            "fsync": "always",
            "nodes": 3,
            "partitions": PARTITIONS,
            "producers": PRODUCERS,
            "record_bytes": RECORD_BYTES,
            "records_per_produce": 1,
            "warmup_s": WARMUP.as_secs(),
            "measure_s": MEASURE.as_secs(),
        },
        "writes": sorted.len(),
        "writes_per_s": writes_per_s,
        "latency_ms": {
            "definition": "client send to acknowledged produce, for produces acknowledged inside the measured window",
            "p50": rank(&sorted, 0.5),
            "p99": rank(&sorted, 0.99),
            "max": rank(&sorted, 1.0),
        },
        "latency_samples_us": latencies_us,
    });
    if let Some(parent) = Path::new(&out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "group commit {group_commit}: {writes_per_s:.1} writes/s, p50 {:.2} ms, p99 {:.2} ms -> {out}",
        rank(&sorted, 0.5),
        rank(&sorted, 0.99)
    );
    Ok(())
}
