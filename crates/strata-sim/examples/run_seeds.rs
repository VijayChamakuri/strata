use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::json;
use strata_check::Outcome;
use strata_sim::{Profile, SimConfig, Simulation, Stats};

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
    let (mut profile, mut from, mut count, mut millis, mut out) = (None, None, None, None, None);
    for pair in command[1..].chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--profile" => profile = Some(value.parse::<Profile>()?),
            "--from" => from = Some(value.parse::<u64>()?),
            "--count" => count = Some(value.parse::<u64>()?),
            "--millis" => millis = Some(value.parse::<u64>()?),
            "--out" => out = Some(value.clone()),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let (Some(profile), Some(from), Some(count), Some(millis), Some(out)) =
        (profile, from, count, millis, out)
    else {
        return Err("usage: run_seeds --profile delay|faults|fsync-lies|membership|topics --from N --count N --millis N --out PATH".into());
    };
    let sha = git(&["rev-parse", "HEAD"])?;
    let dirty = !git(&["status", "--porcelain"])?.is_empty();
    let config = SimConfig { millis, profile };

    let mut violations = Vec::new();
    let mut unknown_seeds = Vec::new();
    let mut first_leader = Vec::new();
    let mut totals = Stats::default();
    let (mut checked_ok, mut checked_violation, mut checked_unknown) = (0, 0, 0);
    for seed in from..from + count {
        let report = Simulation::new(seed, config).run();
        let stats = report.stats;
        totals.crashes += stats.crashes;
        totals.partitions += stats.partitions;
        totals.dropped += stats.dropped;
        totals.duplicated += stats.duplicated;
        totals.completed += stats.completed;
        totals.indeterminate += stats.indeterminate;
        totals.failed += stats.failed;
        totals.duplicates_suppressed += stats.duplicates_suppressed;
        totals.snapshots += stats.snapshots;
        totals.install_snapshots += stats.install_snapshots;
        totals.membership_changes += stats.membership_changes;
        totals.produced += stats.produced;
        totals.fetched += stats.fetched;
        totals.commits_accepted += stats.commits_accepted;
        totals.commits_rejected += stats.commits_rejected;
        totals.compactions += stats.compactions;
        totals.generations += stats.generations;
        match report.linearizability {
            Some(Outcome::Ok) => checked_ok += 1,
            Some(Outcome::Violation { .. }) => checked_violation += 1,
            Some(Outcome::Unknown { .. }) => {
                checked_unknown += 1;
                unknown_seeds.push(seed);
            }
            None => {}
        }
        first_leader.extend(report.first_leader_ms);
        if let Some(message) = report.violation {
            println!("{message}");
            violations.push(json!({ "seed": seed, "message": message }));
        }
    }
    first_leader.sort_unstable();
    let rank = |p: f64| {
        let index = ((p * first_leader.len() as f64).ceil() as usize).max(1) - 1;
        first_leader.get(index).copied()
    };

    let injected = [strata_raft::INJECTED, strata_broker::INJECTED].concat();
    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "cpu": cpu(),
        "injected": injected,
        "profile": profile.name(),
        "seed_from": from,
        "seed_count": count,
        "virtual_millis_per_run": millis,
        "runs": count,
        "crashes": totals.crashes,
        "partitions": totals.partitions,
        "messages_dropped": totals.dropped,
        "messages_duplicated": totals.duplicated,
        "ops_completed": totals.completed,
        "ops_indeterminate": totals.indeterminate,
        "ops_failed": totals.failed,
        "duplicates_suppressed": totals.duplicates_suppressed,
        "snapshots": totals.snapshots,
        "install_snapshots_sent": totals.install_snapshots,
        "membership_changes": totals.membership_changes,
        "records_produced": totals.produced,
        "records_fetched": totals.fetched,
        "commits_accepted": totals.commits_accepted,
        "commits_rejected": totals.commits_rejected,
        "compactions": totals.compactions,
        "group_generations": totals.generations,
        "checker": {
            "ok": checked_ok,
            "violation": checked_violation,
            "unknown": checked_unknown,
            "unknown_seeds": unknown_seeds,
        },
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
        "{} {count} runs, {} violations, checker {checked_ok} ok / {checked_violation} violation / {checked_unknown} unknown -> {out}",
        profile.name(),
        report["violation_count"],
    );
    Ok(())
}
