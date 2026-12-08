use strata_log::{Log, LogConfig};
use strata_server::FsDisk;
use tokio::net::TcpListener;

#[tokio::test]
async fn health_and_log_round_trip_over_grpc() {
    let dir = tempfile::tempdir().unwrap();
    let log = Log::open(FsDisk::open(dir.path()).unwrap(), LogConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(strata_server::serve(listener, 7, log));

    let health = strata_server::health(&addr).await.unwrap();
    assert_eq!(health.node_id, 7);
    assert_eq!(health.version, env!("CARGO_PKG_VERSION"));

    assert_eq!(
        strata_server::append(&addr, b"a".to_vec()).await.unwrap(),
        0
    );
    assert_eq!(
        strata_server::append(&addr, b"b".to_vec()).await.unwrap(),
        1
    );
    let records = strata_server::read(&addr, 1, 10).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        (records[0].offset, records[0].value.as_slice()),
        (1, &b"b"[..])
    );
    server.abort();
}
