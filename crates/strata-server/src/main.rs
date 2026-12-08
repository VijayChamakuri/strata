use std::env;
use std::error::Error;
use std::process::ExitCode;

use strata_log::{FsyncPolicy, Log, LogConfig};
use strata_server::FsDisk;
use tokio::net::TcpListener;

const DEFAULT_CLIENT_ADDR: &str = "127.0.0.1:7101";
const DEFAULT_NODE_ID: u64 = 1;
const DEFAULT_DATA_DIR: &str = "./data/node-1";

const USAGE: &str = "usage: strata serve | strata health ADDR | strata append ADDR VALUE | strata read ADDR FROM_OFFSET MAX";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve"] => serve().await,
        ["health", addr] => health(addr).await,
        ["append", addr, value] => append(addr, value).await,
        ["read", addr, from, max] => read(addr, from, max).await,
        _ => {
            eprintln!("{USAGE}");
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

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

async fn serve() -> Result<(), Box<dyn Error>> {
    let addr = env_or("STRATA_CLIENT_ADDR", DEFAULT_CLIENT_ADDR);
    let node_id = match env::var("STRATA_NODE_ID") {
        Ok(raw) => raw.parse()?,
        Err(_) => DEFAULT_NODE_ID,
    };
    let data_dir = env_or("STRATA_DATA_DIR", DEFAULT_DATA_DIR);
    let fsync: FsyncPolicy = env_or("STRATA_FSYNC", "always").parse()?;
    let config = LogConfig {
        fsync,
        ..LogConfig::default()
    };
    let log = Log::open(FsDisk::open(&data_dir)?, config)?;
    let listener = TcpListener::bind(&addr).await?;
    eprintln!(
        "strata node {node_id} serving on {} with data in {data_dir}",
        listener.local_addr()?
    );
    strata_server::serve(listener, node_id, log).await?;
    Ok(())
}

async fn health(addr: &str) -> Result<(), Box<dyn Error>> {
    let response = strata_server::health(addr).await?;
    println!("node_id={} version={}", response.node_id, response.version);
    Ok(())
}

async fn append(addr: &str, value: &str) -> Result<(), Box<dyn Error>> {
    let offset = strata_server::append(addr, value.as_bytes().to_vec()).await?;
    println!("{offset}");
    Ok(())
}

async fn read(addr: &str, from: &str, max: &str) -> Result<(), Box<dyn Error>> {
    for record in strata_server::read(addr, from.parse()?, max.parse()?).await? {
        println!(
            "{} {}",
            record.offset,
            String::from_utf8_lossy(&record.value)
        );
    }
    Ok(())
}
