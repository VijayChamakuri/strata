use std::fs;
use std::process::Command;

use hdrhistogram::Histogram;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct LatencyMs {
    pub min: f64,
    pub p50: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
}

impl LatencyMs {
    pub fn from_histogram(hist: &Histogram<u64>) -> Self {
        if hist.is_empty() {
            return Self {
                min: 0.0,
                p50: 0.0,
                p99: 0.0,
                p999: 0.0,
                max: 0.0,
            };
        }
        Self {
            min: hist.min() as f64 / 1000.0,
            p50: hist.value_at_quantile(0.5) as f64 / 1000.0,
            p99: hist.value_at_quantile(0.99) as f64 / 1000.0,
            p999: hist.value_at_quantile(0.999) as f64 / 1000.0,
            max: hist.max() as f64 / 1000.0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RecoveryMs {
    pub definition: String,
    pub min: f64,
    pub median: f64,
    pub p90: f64,
    pub max: f64,
    pub samples: Vec<f64>,
}

impl RecoveryMs {
    pub fn from_samples(samples: Vec<f64>) -> Self {
        let mut sorted = samples.clone();
        sorted.sort_by(f64::total_cmp);
        let rank = |p: f64| -> f64 {
            if sorted.is_empty() {
                return 0.0;
            }
            let idx = ((p * sorted.len() as f64).ceil() as usize).max(1) - 1;
            sorted[idx.min(sorted.len() - 1)]
        };
        Self {
            definition: "leader SIGKILL invocation to first committed write on the new leader"
                .to_string(),
            min: rank(0.0),
            median: rank(0.5),
            p90: rank(0.9),
            max: rank(1.0),
            samples,
        }
    }
}

pub fn new_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid histogram bounds")
}

pub fn grpc_error_kind(status: &tonic::Status) -> String {
    let msg = status.message().to_ascii_lowercase();
    if status.code() == tonic::Code::DeadlineExceeded
        || msg.contains("timeout")
        || msg.contains("timed out")
    {
        return "timeout".to_string();
    }
    format!("grpc:{:?}", status.code())
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let out = Command::new(program).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

pub fn git_sha() -> String {
    std::env::var("STRATA_GIT_SHA")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| command_output("git", &["rev-parse", "HEAD"]))
        .unwrap_or_else(|| "unknown".to_string())
}

pub fn git_dirty() -> bool {
    if let Ok(val) = std::env::var("STRATA_GIT_DIRTY") {
        return val == "true" || val == "1";
    }
    command_output("git", &["status", "--porcelain"]).is_some_and(|s| !s.is_empty())
}

pub fn kernel() -> String {
    command_output("uname", &["-r"]).unwrap_or_else(|| "unknown".to_string())
}

pub fn cpu() -> String {
    command_output("sysctl", &["-n", "machdep.cpu.brand_string"])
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
