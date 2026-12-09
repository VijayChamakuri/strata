use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tonic::transport::{Channel, Endpoint};

use crate::report::grpc_error_kind;
use crate::workload::KvDriver;

pub mod mvccpb {
    tonic::include_proto!("mvccpb");
}

pub mod etcdserverpb {
    tonic::include_proto!("etcdserverpb");
}

use etcdserverpb::kv_client::KvClient;
use etcdserverpb::maintenance_client::MaintenanceClient;
use etcdserverpb::{PutRequest, RangeRequest, StatusRequest};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct EtcdDriver {
    endpoints: Arc<Vec<String>>,
    channels: Arc<Vec<Channel>>,
    cursor: Arc<AtomicUsize>,
}

impl EtcdDriver {
    pub fn connect(endpoints: Vec<String>) -> Result<Self, String> {
        if endpoints.is_empty() {
            return Err("etcd requires at least one endpoint".to_string());
        }
        let mut channels = Vec::with_capacity(endpoints.len());
        for addr in &endpoints {
            let endpoint = Endpoint::from_shared(format!("http://{addr}"))
                .map_err(|e| format!("invalid endpoint {addr}: {e}"))?
                .tcp_nodelay(true)
                .connect_timeout(CONNECT_TIMEOUT)
                .timeout(REQUEST_TIMEOUT);
            channels.push(endpoint.connect_lazy());
        }
        Ok(Self {
            endpoints: Arc::new(endpoints),
            channels: Arc::new(channels),
            cursor: Arc::new(AtomicUsize::new(0)),
        })
    }
}

impl KvDriver for EtcdDriver {
    fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    async fn put(
        &self,
        _client_id: u64,
        _op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), String> {
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        let len = self.channels.len();
        let mut last_err = "grpc:Unavailable".to_string();
        for offset in 0..len {
            let idx = (start + offset) % len;
            let mut client = KvClient::new(self.channels[idx].clone());
            let req = PutRequest {
                key: key.clone(),
                value: value.clone(),
                ..PutRequest::default()
            };
            match client.put(req).await {
                Ok(_) => return Ok(()),
                Err(status) => last_err = grpc_error_kind(&status),
            }
        }
        Err(last_err)
    }

    async fn get(
        &self,
        _client_id: u64,
        _op_id: u64,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, String> {
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        let len = self.channels.len();
        let mut last_err = "grpc:Unavailable".to_string();
        for offset in 0..len {
            let idx = (start + offset) % len;
            let mut client = KvClient::new(self.channels[idx].clone());
            let req = RangeRequest {
                key: key.clone(),
                serializable: false,
                ..RangeRequest::default()
            };
            match client.range(req).await {
                Ok(resp) => {
                    return Ok(resp.into_inner().kvs.into_iter().next().map(|kv| kv.value));
                }
                Err(status) => last_err = grpc_error_kind(&status),
            }
        }
        Err(last_err)
    }

    async fn leader_endpoint(&self) -> Result<String, String> {
        for (idx, channel) in self.channels.iter().enumerate() {
            let mut client = MaintenanceClient::new(channel.clone());
            if let Ok(resp) = client.status(StatusRequest {}).await {
                let status = resp.into_inner();
                let member_id = status.header.map_or(0, |h| h.member_id);
                if status.leader != 0 && member_id == status.leader {
                    return Ok(self.endpoints[idx].clone());
                }
            }
        }
        Err("no etcd leader found".to_string())
    }

    async fn put_endpoint(
        &self,
        endpoint: &str,
        _client_id: u64,
        _op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        limit: Duration,
    ) -> Result<(), String> {
        let Some(idx) = self.endpoints.iter().position(|addr| addr == endpoint) else {
            return Err("etcd:UnknownEndpoint".to_string());
        };
        let mut client = KvClient::new(self.channels[idx].clone());
        let mut req = tonic::Request::new(PutRequest {
            key,
            value,
            ..PutRequest::default()
        });
        req.set_timeout(limit);
        match tokio::time::timeout(limit, client.put(req)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(status)) => Err(grpc_error_kind(&status)),
            Err(_) => Err("timeout".to_string()),
        }
    }
}
