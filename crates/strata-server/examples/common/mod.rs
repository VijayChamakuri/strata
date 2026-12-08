use std::env;
use std::error::Error;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};

use strata_core::NodeId;

pub const CLIENT_ADDRS: [&str; 3] = ["127.0.0.1:7101", "127.0.0.1:7102", "127.0.0.1:7103"];
const PEERS: &str = "1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113";

pub fn output(program: &str, args: &[&str]) -> Result<String, Box<dyn Error>> {
    let output = Command::new(program).args(args).output()?;
    if !output.status.success() {
        return Err(format!("{program} {args:?} failed").into());
    }
    Ok(String::from_utf8(output.stdout)?.trim().to_string())
}

pub fn cpu() -> String {
    output("sysctl", &["-n", "machdep.cpu.brand_string"])
        .ok()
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

pub fn strata_binary() -> Result<PathBuf, Box<dyn Error>> {
    let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let mut args = vec!["build", "-q", "-p", "strata-server", "--bin", "strata"];
    if !cfg!(debug_assertions) {
        args.push("--release");
    }
    output(&cargo, &args)?;
    let examples = env::current_exe()?;
    Ok(examples
        .parent()
        .and_then(Path::parent)
        .ok_or("unexpected example location")?
        .join("strata"))
}

pub fn spawn(
    binary: &Path,
    dir: &Path,
    id: NodeId,
    group_commit: &str,
) -> Result<Child, Box<dyn Error>> {
    let data = dir.join(format!("node-{id}"));
    Ok(Command::new(binary)
        .arg("serve")
        .env("STRATA_NODE_ID", id.to_string())
        .env("STRATA_CLIENT_ADDR", CLIENT_ADDRS[id as usize - 1])
        .env("STRATA_PEERS", PEERS)
        .env("STRATA_DATA_DIR", &data)
        .env("STRATA_GROUP_COMMIT", group_commit)
        .stderr(File::create(dir.join(format!("node-{id}.log")))?)
        .spawn()?)
}
