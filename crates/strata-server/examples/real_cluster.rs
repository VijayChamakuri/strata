mod common;
#[path = "../tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use common::{CLIENT_ADDRS, cpu, output, spawn, strata_binary};
use serde_json::json;
use strata_check::Outcome;
use strata_core::NodeId;
use strata_proto::v1::PutRequest;
use strata_server::cluster_client;
use support::{Workload, lost_acknowledged_writes};

async fn first_committed_write(round: u64, killed: NodeId) -> Instant {
    loop {
        for id in (1..=3).filter(|&id| id != killed) {
            let Ok(mut client) = cluster_client(CLIENT_ADDRS[id as usize - 1]) else {
                continue;
            };
            let request = PutRequest {
                client_id: 1_000_000,
                op_id: round,
                key: b"probe".to_vec(),
                value: round.to_le_bytes().to_vec(),
            };
            if client.put(request).await.is_ok_and(|r| r.into_inner().ok) {
                return Instant::now();
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn rank(sorted: &[f64], p: f64) -> f64 {
    sorted[((p * sorted.len() as f64).ceil() as usize).max(1) - 1]
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let (mut kills, mut out) = (None, None);
    for pair in command[1..].chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--kills" => kills = Some(value.parse::<u64>()?),
            "--out" => out = Some(value.clone()),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let (Some(kills), Some(out)) = (kills, out) else {
        return Err("usage: real_cluster --kills N --out PATH".into());
    };
    let sha = output("git", &["rev-parse", "HEAD"])?;
    let dirty = !output("git", &["status", "--porcelain"])?.is_empty();
    let binary = strata_binary()?;
    let dir = tempfile::tempdir()?;
    let mut children = BTreeMap::new();
    for id in 1..=3 {
        children.insert(id, spawn(&binary, dir.path(), id, "on")?);
    }
    let workload = Workload::new(
        (1..=3)
            .map(|id| (id, CLIENT_ADDRS[id as usize - 1].to_string()))
            .collect(),
    );
    while workload.leader().await.is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let clients = workload.spawn(3);

    let mut recovery_ms = Vec::new();
    for round in 1..=kills {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let leader = loop {
            if let Some(leader) = workload.leader().await {
                break leader.node_id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let child = children.get_mut(&leader).ok_or("unknown leader")?;
        let killed_at = Instant::now();
        child.kill()?;
        child.wait()?;
        let recovered_at = first_committed_write(round, leader).await;
        recovery_ms.push((recovered_at - killed_at).as_secs_f64() * 1000.0);
        children.insert(leader, spawn(&binary, dir.path(), leader, "on")?);
        println!(
            "kill {round}: leader {leader}, recovered in {:.1} ms",
            recovery_ms[recovery_ms.len() - 1]
        );
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    workload.stop(clients).await;

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut converged = false;
    while !converged && Instant::now() < deadline {
        converged = workload.converged(&[1, 2, 3]).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let finals = workload.final_reads().await;
    let outcome = workload.check();
    let lost = lost_acknowledged_writes(&workload.history.lock().unwrap(), &finals);
    let split_terms = workload.terms_with_two_leaders();
    let (completed, indeterminate) = workload.counts();
    for child in children.values_mut() {
        child.kill()?;
        child.wait()?;
    }

    let mut sorted = recovery_ms.clone();
    sorted.sort_by(f64::total_cmp);
    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "kills": kills,
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "cpu": cpu(),
        "label": "Mac development check",
        "fsync": "always",
        "clients": 3,
        "ops_completed": completed,
        "ops_indeterminate": indeterminate,
        "linearizability": format!("{outcome:?}"),
        "lost_acknowledged_writes": lost,
        "terms_with_two_leaders": split_terms,
        "final_states_converged": converged,
        "recovery_ms": {
            "definition": "SIGKILL of the leader process to the first successful committed client write on the new leader",
            "min": rank(&sorted, 0.0),
            "median": rank(&sorted, 0.5),
            "p90": rank(&sorted, 0.9),
            "max": rank(&sorted, 1.0),
            "samples": recovery_ms,
        },
    });
    if let Some(parent) = Path::new(&out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "{kills} kills: linearizability {outcome:?}, lost acknowledged writes {lost}, recovery median {:.1} ms -> {out}",
        rank(&sorted, 0.5)
    );
    if outcome != Outcome::Ok || lost > 0 || split_terms > 0 || !converged {
        return Err("real-socket checks failed".into());
    }
    Ok(())
}
