use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Instant;

use serde_json::json;
use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_server::FsDisk;

struct Args {
    records: usize,
    value_bytes: usize,
    fsync: String,
    hardware: String,
    out: String,
}

fn parse_args(args: &[String]) -> Result<Args, Box<dyn Error>> {
    let mut parsed = Args {
        records: 0,
        value_bytes: 0,
        fsync: String::new(),
        hardware: String::new(),
        out: String::new(),
    };
    for pair in args.chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--records" => parsed.records = value.parse()?,
            "--value-bytes" => parsed.value_bytes = value.parse()?,
            "--fsync" => parsed.fsync = value.clone(),
            "--hardware" => parsed.hardware = value.clone(),
            "--out" => parsed.out = value.clone(),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    if parsed.records == 0
        || parsed.fsync.is_empty()
        || parsed.hardware.is_empty()
        || parsed.out.is_empty()
    {
        return Err("usage: append_bench --records N --value-bytes B --fsync always|never --hardware LABEL --out PATH".into());
    }
    Ok(parsed)
}

fn git(args: &[&str]) -> Result<String, Box<dyn Error>> {
    let output = Command::new("git").args(args).output()?;
    if !output.status.success() {
        return Err(format!("git {args:?} failed").into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

fn percentile_us(sorted_ns: &[u64], p: f64) -> f64 {
    let rank = ((p * sorted_ns.len() as f64).ceil() as usize).clamp(1, sorted_ns.len());
    sorted_ns[rank - 1] as f64 / 1000.0
}

fn main() -> Result<(), Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let args = parse_args(&command[1..])?;
    let fsync: FsyncPolicy = args.fsync.parse()?;
    let sha = git(&["rev-parse", "HEAD"])?;
    let dirty = !git(&["status", "--porcelain"])?.is_empty();

    let dir = tempfile::tempdir()?;
    let config = LogConfig {
        fsync,
        ..LogConfig::default()
    };
    let mut log = Log::open(FsDisk::open(dir.path())?, config)?;
    let value = vec![0xAB; args.value_bytes];
    let mut samples_ns = Vec::with_capacity(args.records);
    let start = Instant::now();
    for _ in 0..args.records {
        let begin = Instant::now();
        log.append(&value)?;
        samples_ns.push(u64::try_from(begin.elapsed().as_nanos())?);
    }
    let total_seconds = start.elapsed().as_secs_f64();

    let mut sorted = samples_ns.clone();
    sorted.sort_unstable();
    let report = json!({
        "command": command,
        "git_sha": sha,
        "git_dirty": dirty,
        "hardware": args.hardware,
        "os": env::consts::OS,
        "fsync": args.fsync,
        "records": args.records,
        "value_bytes": args.value_bytes,
        "total_seconds": total_seconds,
        "appends_per_second": args.records as f64 / total_seconds,
        "latency_us": {
            "p50": percentile_us(&sorted, 0.50),
            "p99": percentile_us(&sorted, 0.99),
            "max": percentile_us(&sorted, 1.0),
        },
        "latency_samples_ns": samples_ns,
    });
    if let Some(parent) = Path::new(&args.out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&args.out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "{} appends/s, p50 {} us, p99 {} us -> {}",
        report["appends_per_second"],
        report["latency_us"]["p50"],
        report["latency_us"]["p99"],
        args.out
    );
    Ok(())
}
