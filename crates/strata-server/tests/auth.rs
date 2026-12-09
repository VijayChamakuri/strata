use strata_proto::v1::StatusRequest;
use strata_proto::v1::cluster_client::ClusterClient;
use strata_raft::RaftConfig;
use strata_server::{ClientToken, ClusterConfig, ClusterNode};
use tokio::net::TcpListener;
use tonic::Code;
use tonic::transport::Endpoint;

const TOKEN: &str = "test-client-token";

async fn status(configured: &str, supplied: &str) -> Result<u64, Code> {
    let dir = tempfile::tempdir().unwrap();
    let client = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{}", client.local_addr().unwrap()))
        .unwrap()
        .connect_lazy();
    let config = ClusterConfig {
        id: 7,
        peers: vec![],
        data_dir: dir.path().to_path_buf(),
        raft: RaftConfig::default(),
        group_commit: true,
    };
    let node = ClusterNode::start_with_client_token(
        config,
        client,
        peer,
        None,
        ClientToken::new(configured).unwrap(),
    )
    .unwrap();
    let result = ClusterClient::with_interceptor(endpoint, ClientToken::new(supplied).unwrap())
        .status(StatusRequest {})
        .await
        .map(|reply| reply.into_inner().node_id)
        .map_err(|status| status.code());
    node.stop().await.unwrap();
    result
}

#[tokio::test]
async fn empty_client_token_keeps_client_rpc_open() {
    assert_eq!(status("", "").await, Ok(7));
}

#[tokio::test]
async fn configured_client_token_rejects_missing_and_wrong_credentials() {
    assert_eq!(status(TOKEN, "").await, Err(Code::Unauthenticated));
    assert_eq!(status(TOKEN, "wrong").await, Err(Code::Unauthenticated));
}

#[tokio::test]
async fn configured_client_token_accepts_the_matching_bearer() {
    assert_eq!(status(TOKEN, TOKEN).await, Ok(7));
}
