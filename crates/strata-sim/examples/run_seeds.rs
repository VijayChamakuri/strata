use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::json;
use strata_sim::{SimConfig, Simulation};

fn git(args: &[&str]) -> Result<String, Box<dyn Error>> {
    let output = Command::new("git").args(args).output()?;
    if !output.status.success() {
        return Err(format!("git {args:?} failed").into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

fn main() -> Result<(), Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let (mut from, mut count, mut millis, mut out) = (None, None, None, None);
    for pair in command[1..].chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--from" => from = Some(value.parse::<u64>()?),
            "--count" => count = Some(value.parse::<u64>()?),
            "--millis" => millis = Some(value.parse::<u64>()?),
            "--out" => out = Some(value.clone()),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let (Some(from), Some(count), Some(millis), Some(out)) = (from, count, millis, out) else {
        return Err("usage: run_seeds --from N --count N --millis N --out PATH".into());
    };
    let sha = git(&["rev-parse", "HEAD"])?;
    let dirty = !git(&["status", "--porcelain"])?.is_empty();
    let config = SimConfig {
        millis,
        ..SimConfig::default()
    };

    let mut violations = Vec::new();
    let mut first_leader = Vec::new();
    for seed in from..from + count {
        match Simulation::new(seed, config).run() {
            Ok(report) => first_leader.push(report.first_leader_ms),
            Err(message) => violations.push(json!({ "seed": seed, "message": message })),
        }
    }
    first_leader.sort_unstable();
    let rank = |p: f64| {
        let index = ((p * first_leader.len() as f64).ceil() as usize).max(1) - 1;
        first_leader.get(index).copied()
    };

    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "seed_from": from,
        "seed_count": count,
        "virtual_millis_per_run": millis,
        "proposals_per_run": config.proposals,
        "runs": count,
        "violation_count": violations.len(),
        "violations": violations,
        "first_leader_virtual_ms": {
            "runs_measured": first_leader.len(),
            "min": rank(0.0),
            "median": rank(0.5),
            "p99": rank(0.99),
            "max": rank(1.0),
        },
    });
    if let Some(parent) = Path::new(&out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "{count} runs, {} violations, first leader ms {} -> {out}",
        report["violation_count"], report["first_leader_virtual_ms"]
    );
    Ok(())
}
