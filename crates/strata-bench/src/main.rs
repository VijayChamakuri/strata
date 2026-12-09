#![forbid(unsafe_code)]

use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
use strata_bench::etcd::EtcdDriver;
use strata_bench::kafka::KafkaDriver;
use strata_bench::report::{cpu, git_dirty, git_sha, kernel};
use strata_bench::strata::StrataDriver;
use strata_bench::workload::{
    run_kv_read, run_kv_write, run_log_consume, run_log_produce, run_recovery,
};

struct Args {
    command: Vec<String>,
    system: String,
    workload: String,
    endpoints: Vec<String>,
    clients: usize,
    value_bytes: Option<usize>,
    warmup_s: u64,
    measure_s: u64,
    partitions: u32,
    topic: String,
    rate: u64,
    kills: u64,
    kill_cmd: Option<String>,
    restart_cmd: Option<String>,
    system_version: String,
    fsync_setting: String,
    settings: Value,
    instance_type: String,
    region: String,
    disk: String,
    out: String,
}

fn parse_args() -> Result<Args, Box<dyn Error>> {
    let command: Vec<String> = env::args().collect();
    let mut system = None;
    let mut workload = None;
    let mut endpoints = None;
    let mut clients = 16usize;
    let mut value_bytes = None;
    let mut warmup_s = 10u64;
    let mut measure_s = 60u64;
    let mut partitions = 3u32;
    let mut topic = "bench".to_string();
    let mut rate = 1000u64;
    let mut kills = 20u64;
    let mut kill_cmd = None;
    let mut restart_cmd = None;
    let mut system_version = "unknown".to_string();
    let mut fsync_setting = "unknown".to_string();
    let mut settings = json!({});
    let mut instance_type = "local".to_string();
    let mut region = "local".to_string();
    let mut disk = "local".to_string();
    let mut out = None;

    for pair in command[1..].chunks(2) {
        let [flag, val] = pair else {
            return Err(format!("missing value for {}", pair[0]).into());
        };
        match flag.as_str() {
            "--system" => system = Some(val.clone()),
            "--workload" => workload = Some(val.clone()),
            "--endpoints" => {
                endpoints = Some(
                    val.split(',')
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect(),
                );
            }
            "--clients" => clients = val.parse()?,
            "--value-bytes" => value_bytes = Some(val.parse()?),
            "--warmup-s" => warmup_s = val.parse()?,
            "--measure-s" => measure_s = val.parse()?,
            "--partitions" => partitions = val.parse()?,
            "--topic" => topic = val.clone(),
            "--rate" => rate = val.parse()?,
            "--kills" => kills = val.parse()?,
            "--kill-cmd" => kill_cmd = Some(val.clone()),
            "--restart-cmd" => restart_cmd = Some(val.clone()),
            "--system-version" => system_version = val.clone(),
            "--fsync-setting" => fsync_setting = val.clone(),
            "--settings" => settings = serde_json::from_str(val)?,
            "--instance-type" => instance_type = val.clone(),
            "--region" => region = val.clone(),
            "--disk" => disk = val.clone(),
            "--out" => out = Some(val.clone()),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }

    let (Some(system), Some(workload), Some(endpoints), Some(out)) =
        (system, workload, endpoints, out)
    else {
        return Err("usage: strata-bench --system strata|etcd|redpanda --workload kv-write|kv-read|log-produce|log-consume|recovery --endpoints HOST:PORT,... --out PATH [options]".into());
    };
    Ok(Args {
        command,
        system,
        workload,
        endpoints,
        clients,
        value_bytes,
        warmup_s,
        measure_s,
        partitions,
        topic,
        rate,
        kills,
        kill_cmd,
        restart_cmd,
        system_version,
        fsync_setting,
        settings,
        instance_type,
        region,
        disk,
        out,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = parse_args()?;
    let value_bytes = args.value_bytes.unwrap_or_else(|| {
        if args.workload.starts_with("log-") {
            1024
        } else {
            256
        }
    });
    let warmup = Duration::from_secs(args.warmup_s);
    let measure = Duration::from_secs(args.measure_s);

    let result: Value = match (args.system.as_str(), args.workload.as_str()) {
        ("strata", "kv-write") => {
            let driver = StrataDriver::connect(args.endpoints.clone())?;
            let r = run_kv_write(driver, args.clients, value_bytes, warmup, measure).await;
            serde_json::to_value(r)?
        }
        ("strata", "kv-read") => {
            let driver = StrataDriver::connect(args.endpoints.clone())?;
            let r = run_kv_read(driver, args.clients, value_bytes, warmup, measure).await?;
            serde_json::to_value(r)?
        }
        ("strata", "log-produce") => {
            let driver = StrataDriver::connect(args.endpoints.clone())?;
            let r = run_log_produce(
                driver,
                &args.topic,
                args.partitions,
                args.clients,
                value_bytes,
                warmup,
                measure,
            )
            .await?;
            serde_json::to_value(r)?
        }
        ("strata", "log-consume") => {
            let driver = StrataDriver::connect(args.endpoints.clone())?;
            let r = run_log_consume(
                driver,
                &args.topic,
                args.partitions,
                args.rate,
                value_bytes,
                warmup,
                measure,
            )
            .await?;
            serde_json::to_value(r)?
        }
        ("strata", "recovery") => {
            let driver = StrataDriver::connect(args.endpoints.clone())?;
            let kill_cmd = args
                .kill_cmd
                .as_deref()
                .ok_or("--kill-cmd is required for recovery")?;
            let restart_cmd = args
                .restart_cmd
                .as_deref()
                .ok_or("--restart-cmd is required for recovery")?;
            let r = run_recovery(
                driver,
                args.kills,
                args.clients,
                value_bytes,
                kill_cmd,
                restart_cmd,
            )
            .await?;
            serde_json::to_value(r)?
        }
        ("etcd", "kv-write") => {
            let driver = EtcdDriver::connect(args.endpoints.clone())?;
            let r = run_kv_write(driver, args.clients, value_bytes, warmup, measure).await;
            serde_json::to_value(r)?
        }
        ("etcd", "kv-read") => {
            let driver = EtcdDriver::connect(args.endpoints.clone())?;
            let r = run_kv_read(driver, args.clients, value_bytes, warmup, measure).await?;
            serde_json::to_value(r)?
        }
        ("etcd", "recovery") => {
            let driver = EtcdDriver::connect(args.endpoints.clone())?;
            let kill_cmd = args
                .kill_cmd
                .as_deref()
                .ok_or("--kill-cmd is required for recovery")?;
            let restart_cmd = args
                .restart_cmd
                .as_deref()
                .ok_or("--restart-cmd is required for recovery")?;
            let r = run_recovery(
                driver,
                args.kills,
                args.clients,
                value_bytes,
                kill_cmd,
                restart_cmd,
            )
            .await?;
            serde_json::to_value(r)?
        }
        ("redpanda", "log-produce") => {
            let driver = KafkaDriver::connect(args.endpoints.clone())?;
            let r = run_log_produce(
                driver,
                &args.topic,
                args.partitions,
                args.clients,
                value_bytes,
                warmup,
                measure,
            )
            .await?;
            serde_json::to_value(r)?
        }
        ("redpanda", "log-consume") => {
            let driver = KafkaDriver::connect(args.endpoints.clone())?;
            let r = run_log_consume(
                driver,
                &args.topic,
                args.partitions,
                args.rate,
                value_bytes,
                warmup,
                measure,
            )
            .await?;
            serde_json::to_value(r)?
        }
        (sys, wl) => {
            return Err(format!("unsupported system/workload combination: {sys} / {wl}").into());
        }
    };

    let report = json!({
        "command": args.command,
        "git_sha": git_sha(),
        "git_dirty": git_dirty(),
        "os": env::consts::OS,
        "arch": env::consts::ARCH,
        "kernel": kernel(),
        "cpu": cpu(),
        "instance_type": args.instance_type,
        "region": args.region,
        "disk": args.disk,
        "system": args.system,
        "system_version": args.system_version,
        "fsync_setting": args.fsync_setting,
        "settings": args.settings,
        "workload": args.workload,
        "endpoints": args.endpoints,
        "clients": args.clients,
        "value_bytes": value_bytes,
        "partitions": args.partitions,
        "warmup_s": args.warmup_s,
        "measure_s": args.measure_s,
        "result": result,
    });
    if let Some(parent) = Path::new(&args.out).parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&args.out, serde_json::to_string_pretty(&report)? + "\n")?;
    println!(
        "{} {} (clients={} value={}B) -> {}",
        args.system, args.workload, args.clients, value_bytes, args.out
    );
    Ok(())
}
