use std::error::Error;
use std::sync::{Arc, Mutex, MutexGuard};

use strata_core::NodeId;
use strata_log::Log;
use strata_proto::v1::log_client::LogClient;
use strata_proto::v1::log_server::LogServer;
use strata_proto::v1::node_client::NodeClient;
use strata_proto::v1::node_server::{Node, NodeServer};
use strata_proto::v1::{
    AppendRequest, AppendResponse, HealthRequest, HealthResponse, ReadRequest, ReadResponse, Record,
};
use tokio::net::TcpListener;
use tonic::service::interceptor::InterceptorLayer;
use tonic::transport::{Channel, Server};
use tonic::{Request, Response, Status};

use crate::transport::tcp_incoming;
use crate::{ClientToken, FsDisk};

const VERSION: &str = env!("CARGO_PKG_VERSION");

pub(crate) struct NodeService {
    pub(crate) node_id: NodeId,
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

struct LogService {
    log: Arc<Mutex<Log<FsDisk>>>,
}

impl LogService {
    fn lock(&self) -> Result<MutexGuard<'_, Log<FsDisk>>, Status> {
        self.log
            .lock()
            .map_err(|_| Status::internal("log lock poisoned"))
    }
}

#[tonic::async_trait]
impl strata_proto::v1::log_server::Log for LogService {
    async fn append(
        &self,
        request: Request<AppendRequest>,
    ) -> Result<Response<AppendResponse>, Status> {
        let offset = self
            .lock()?
            .append(&request.into_inner().value)
            .map_err(|err| Status::internal(err.to_string()))?;
        Ok(Response::new(AppendResponse { offset }))
    }

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<ReadResponse>, Status> {
        let request = request.into_inner();
        let records = self
            .lock()?
            .read(request.from_offset, request.max_records as usize)
            .map_err(|err| Status::internal(err.to_string()))?
            .into_iter()
            .map(|(offset, value)| Record { offset, value })
            .collect();
        Ok(Response::new(ReadResponse { records }))
    }
}

pub async fn serve(
    listener: TcpListener,
    node_id: NodeId,
    log: Log<FsDisk>,
) -> Result<(), tonic::transport::Error> {
    serve_with_client_token(listener, node_id, log, ClientToken::default()).await
}

pub async fn serve_with_client_token(
    listener: TcpListener,
    node_id: NodeId,
    log: Log<FsDisk>,
    token: ClientToken,
) -> Result<(), tonic::transport::Error> {
    let log = Arc::new(Mutex::new(log));
    Server::builder()
        .layer(InterceptorLayer::new(move |request| {
            token.authorize(request)
        }))
        .add_service(NodeServer::new(NodeService { node_id }))
        .add_service(LogServer::new(LogService { log }))
        .serve_with_incoming(tcp_incoming(listener))
        .await
}

async fn channel(addr: &str) -> Result<Channel, Box<dyn Error>> {
    Ok(Channel::from_shared(format!("http://{addr}"))?
        .tcp_nodelay(true)
        .connect()
        .await?)
}

pub async fn health(addr: &str) -> Result<HealthResponse, Box<dyn Error>> {
    let mut client = NodeClient::with_interceptor(channel(addr).await?, ClientToken::from_env()?);
    Ok(client.health(HealthRequest {}).await?.into_inner())
}

pub async fn append(addr: &str, value: Vec<u8>) -> Result<u64, Box<dyn Error>> {
    let mut client = LogClient::with_interceptor(channel(addr).await?, ClientToken::from_env()?);
    Ok(client
        .append(AppendRequest { value })
        .await?
        .into_inner()
        .offset)
}

pub async fn read(
    addr: &str,
    from_offset: u64,
    max_records: u32,
) -> Result<Vec<Record>, Box<dyn Error>> {
    let mut client = LogClient::with_interceptor(channel(addr).await?, ClientToken::from_env()?);
    let request = ReadRequest {
        from_offset,
        max_records,
    };
    Ok(client.read(request).await?.into_inner().records)
}
