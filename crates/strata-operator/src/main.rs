#![forbid(unsafe_code)]

use std::env;
use std::error::Error;
use std::process::ExitCode;

use kube::CustomResourceExt;
use strata_operator::controller;
use strata_operator::crd::StrataCluster;
use strata_operator::load::{LoadConfig, leader_pod, pod_id, run_load, send_control};

fn parse_load(args: &[&str]) -> Result<LoadConfig, Box<dyn Error>> {
    let mut config = LoadConfig {
        service: "strata.default.svc.cluster.local:7101".to_string(),
        cluster: "strata".to_string(),
        namespace: "default".to_string(),
        prefix: "run".to_string(),
        clients: 3,
        retry_ms: 5000,
        keys: 24,
        sleep_ms: 25,
        duration_secs: None,
        allow_failed_writes: false,
    };
    let mut i = 0;
    while i < args.len() {
        match args[i] {
            "--allow-failed-writes" => {
                config.allow_failed_writes = true;
                i += 1;
            }
            flag => {
                let value = *args.get(i + 1).ok_or_else(|| format!("missing {flag}"))?;
                match flag {
                    "--service" => config.service = value.to_string(),
                    "--cluster" => config.cluster = value.to_string(),
                    "--namespace" => config.namespace = value.to_string(),
                    "--prefix" => config.prefix = value.to_string(),
                    "--clients" => config.clients = value.parse()?,
                    "--retry-ms" => config.retry_ms = value.parse()?,
                    "--keys" => config.keys = value.parse()?,
                    "--sleep-ms" => config.sleep_ms = value.parse()?,
                    "--duration-secs" => config.duration_secs = Some(value.parse()?),
                    other => return Err(format!("unknown flag {other}").into()),
                }
                i += 2;
            }
        }
    }
    Ok(config)
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match refs.as_slice() {
        ["crd"] => serde_json::to_string_pretty(&StrataCluster::crd())
            .map(|out| println!("{out}"))
            .map_err(|e| -> Box<dyn Error> { Box::new(e) }),
        ["load", rest @ ..] => match parse_load(rest) {
            Ok(config) => run_load(config).await,
            Err(err) => Err(err),
        },
        ["stop"] => send_control("stop").await,
        ["mark-fault"] => send_control("fault").await,
        ["leader-pod", cluster, namespace] => leader_pod(cluster, namespace)
            .await
            .map(|name| println!("{name}")),
        ["pod-id", addr] => pod_id(addr).await.map(|id| println!("{id}")),
        [] => controller::run().await,
        _ => {
            eprintln!("usage: strata-operator [crd | load ... | stop | mark-fault]");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
