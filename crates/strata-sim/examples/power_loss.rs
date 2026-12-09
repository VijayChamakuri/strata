use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::json;
use strata_sim::run_power_loss;

fn git(args: &[&str]) -> Result<String, Box<dyn Error>> {
    let output = Command::new("git").args(args).output()?;
    if !output.status.success() {
        return Err(format!("git {args:?} failed").into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

fn cpu() -> String {
    Command::new("sysctl")
        .args(["-n", "machdep.cpu.brand_string"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|name| name.trim().to_string())
        .or_else(|| {
            fs::read_to_string("/proc/cpuinfo")
                .ok()?
                .lines()
                .find_map(|line| {
                    line.strip_prefix("model name")
                        .and_then(|rest| rest.split(':').nth(1))
                        .map(|name| name.trim().to_string())
                })
        })
        .unwrap_or_else(|| "unknown".to_string())
}

fn main() -> Result<(), Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let (mut from, mut count, mut out) = (None, None, None);
    for pair in command[1..].chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--from" => from = Some(value.parse::<u64>()?),
            "--count" => count = Some(value.parse::<u64>()?),
            "--out" => out = Some(value.clone()),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let (Some(from), Some(count), Some(out)) = (from, count, out) else {
        return Err("usage: power_loss --from N --count N --out PATH".into());
    };
    let sha = git(&["rev-parse", "HEAD"])?;
    let dirty = !git(&["status", "--porcelain"])?.is_empty();

    let mut power_losses = 0u64;
    let mut full_cluster_power_losses = 0u64;
    let mut acknowledged_writes = 0u64;
    let mut acknowledged_writes_lost = 0u64;
    let mut recovery_errors = 0u64;
    let mut violations = Vec::new();
    for seed in from..from + count {
        let r = run_power_loss(seed);
        power_losses += r.power_losses;
        full_cluster_power_losses += r.full_cluster_power_losses;
        acknowledged_writes += r.acknowledged_writes;
        acknowledged_writes_lost += r.acknowledged_writes_lost;
        recovery_errors += r.recovery_errors;
        if let Some(message) = r.violation {
            println!("{message}");
            violations.push(json!({ "seed": seed, "message": message }));
        }
    }

    let injected = [strata_raft::INJECTED, strata_broker::INJECTED].concat();
    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "cpu": cpu(),
        "injected": injected,
        "seed_from": from,
        "seed_count": count,
        "runs": count,
        "torn_writes": true,
        "fsync_lies": false,
        "power_losses": power_losses,
        "full_cluster_power_losses": full_cluster_power_losses,
        "acknowledged_writes": acknowledged_writes,
        "acknowledged_writes_lost": acknowledged_writes_lost,
        "recovery_errors": recovery_errors,
        "violation_count": violations.len(),
        "violations": violations,
    });
    if let Some(parent) = Path::new(&out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "power-loss {count} runs: {power_losses} power losses ({full_cluster_power_losses} full-cluster), {acknowledged_writes} acked writes, {acknowledged_writes_lost} lost, {} violations -> {out}",
        violations.len()
    );
    Ok(())
}
