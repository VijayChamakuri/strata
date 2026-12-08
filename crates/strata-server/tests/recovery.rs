use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

fn start(data_dir: &Path) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_strata"))
        .arg("serve")
        .env("STRATA_DATA_DIR", data_dir)
        .env("STRATA_CLIENT_ADDR", "127.0.0.1:0")
        .env("STRATA_FSYNC", "always")
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    stderr.read_line(&mut line).unwrap();
    let addr = line
        .split("serving on ")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no address in {line:?}"))
        .to_string();
    (child, addr)
}

#[tokio::test]
async fn acked_appends_survive_kill_9() {
    let dir = tempfile::tempdir().unwrap();
    let (mut child, addr) = start(dir.path());
    let mut acked = Vec::new();
    for i in 0..200 {
        let value = format!("value-{i}").into_bytes();
        let offset = strata_server::append(&addr, value.clone()).await.unwrap();
        acked.push((offset, value));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    let (mut child, addr) = start(dir.path());
    let records = strata_server::read(&addr, 0, 1000).await.unwrap();
    let recovered: Vec<_> = records.into_iter().map(|r| (r.offset, r.value)).collect();
    assert_eq!(recovered, acked);
    assert_eq!(
        strata_server::append(&addr, b"after".to_vec())
            .await
            .unwrap(),
        200
    );
    child.kill().unwrap();
    child.wait().unwrap();
}
