#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use kube::CustomResourceExt;
use strata_operator::controller;
use strata_operator::crd::StrataCluster;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let result = match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["crd"] => serde_json::to_string_pretty(&StrataCluster::crd())
            .map(|out| println!("{out}"))
            .map_err(|e| -> Box<dyn std::error::Error> { Box::new(e) }),
        [] => controller::run().await,
        _ => {
            eprintln!("usage: strata-operator [crd]");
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
