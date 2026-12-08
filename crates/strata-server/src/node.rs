use strata_core::NodeId;
use strata_proto::v1::node_client::NodeClient;
use strata_proto::v1::node_server::{Node, NodeServer};
use strata_proto::v1::{HealthRequest, HealthResponse};
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Copy)]
pub struct NodeService {
    node_id: NodeId,
}

impl NodeService {
    pub fn new(node_id: NodeId) -> Self {
        Self { node_id }
    }
}

#[tonic::async_trait]
impl Node for NodeService {
    async fn health(&self, _: Request<HealthRequest>) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse {
            node_id: self.node_id,
            version: VERSION.to_string(),
        }))
    }
}

pub async fn serve(listener: TcpListener, node_id: NodeId) -> Result<(), tonic::transport::Error> {
    Server::builder()
        .add_service(NodeServer::new(NodeService::new(node_id)))
        .serve_with_incoming(TcpIncoming::from(listener))
        .await
}

pub async fn health(addr: &str) -> Result<HealthResponse, Box<dyn std::error::Error>> {
    let mut client = NodeClient::connect(format!("http://{addr}")).await?;
    Ok(client.health(HealthRequest {}).await?.into_inner())
}
