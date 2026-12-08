use std::env;
use std::error::Error;
use std::process::ExitCode;

use tokio::net::TcpListener;

const DEFAULT_CLIENT_ADDR: &str = "127.0.0.1:7101";
const DEFAULT_NODE_ID: u64 = 1;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve"] => serve().await,
        ["health", addr] => health(addr).await,
        _ => {
            eprintln!("usage: strata serve | strata health ADDR");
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

async fn serve() -> Result<(), Box<dyn Error>> {
    let addr = env::var("STRATA_CLIENT_ADDR").unwrap_or_else(|_| DEFAULT_CLIENT_ADDR.to_string());
    let node_id = match env::var("STRATA_NODE_ID") {
        Ok(raw) => raw.parse()?,
        Err(_) => DEFAULT_NODE_ID,
    };
    let listener = TcpListener::bind(&addr).await?;
    eprintln!(
        "strata node {node_id} serving on {}",
        listener.local_addr()?
    );
    strata_server::serve(listener, node_id).await?;
    Ok(())
}

async fn health(addr: &str) -> Result<(), Box<dyn Error>> {
    let response = strata_server::health(addr).await?;
    println!("node_id={} version={}", response.node_id, response.version);
    Ok(())
}
