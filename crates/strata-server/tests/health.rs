use tokio::net::TcpListener;

#[tokio::test]
async fn health_reports_node_id_and_version() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(strata_server::serve(listener, 7));
    let response = strata_server::health(&addr.to_string()).await.unwrap();
    assert_eq!(response.node_id, 7);
    assert_eq!(response.version, env!("CARGO_PKG_VERSION"));
    server.abort();
}
