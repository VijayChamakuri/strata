use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use strata_proto::v1::broker_client::BrokerClient;
use strata_proto::v1::cluster_client::ClusterClient;
use strata_proto::v1::{CreateTopic, Fetch, GetRequest, Produce, PutRequest, StatusRequest};
use tonic::transport::{Channel, Endpoint};

use crate::report::grpc_error_kind;
use crate::workload::{KvDriver, LogDriver};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RETRIES: usize = 8;

#[derive(Clone)]
pub struct StrataDriver {
    endpoints: Arc<Vec<String>>,
    channels: Arc<Vec<Channel>>,
    leader: Arc<AtomicUsize>,
}

impl StrataDriver {
    pub fn connect(endpoints: Vec<String>) -> Result<Self, String> {
        if endpoints.is_empty() {
            return Err("strata requires at least one endpoint".to_string());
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
            leader: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub async fn raft_status(&self) -> Value {
        let mut nodes = Vec::new();
        for (endpoint, channel) in self.endpoints.iter().zip(self.channels.iter()) {
            let mut client = ClusterClient::new(channel.clone());
            let status = client
                .status(StatusRequest {})
                .await
                .ok()
                .map(|r| r.into_inner());
            nodes.push(json!({
                "endpoint": endpoint,
                "term": status.as_ref().map(|s| s.term),
                "leader": status.as_ref().map(|s| s.leader),
                "snapshots_installed": status.map(|s| s.snapshots_installed),
            }));
        }
        Value::Array(nodes)
    }

    fn update_leader(&self, current: usize, hint: u64) -> usize {
        let len = self.channels.len();
        let next = if hint > 0 && (hint as usize) <= len && (hint as usize - 1) != current {
            hint as usize - 1
        } else {
            (current + 1) % len
        };
        self.leader.store(next, Ordering::Relaxed);
        next
    }
}

impl KvDriver for StrataDriver {
    fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    async fn put(
        &self,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), String> {
        let mut idx = self.leader.load(Ordering::Relaxed) % self.channels.len();
        let mut last_err = "strata:NotLeader".to_string();
        for _ in 0..MAX_RETRIES {
            let mut client = ClusterClient::new(self.channels[idx].clone());
            let req = PutRequest {
                client_id,
                op_id,
                key: key.clone(),
                value: value.clone(),
            };
            match client.put(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    if inner.ok {
                        self.leader.store(idx, Ordering::Relaxed);
                        return Ok(());
                    }
                    last_err = "strata:NotLeader".to_string();
                    idx = self.update_leader(idx, inner.leader_hint);
                }
                Err(status) => {
                    last_err = grpc_error_kind(&status);
                    idx = self.update_leader(idx, 0);
                }
            }
        }
        Err(last_err)
    }

    async fn get(
        &self,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, String> {
        let mut idx = self.leader.load(Ordering::Relaxed) % self.channels.len();
        let mut last_err = "strata:NotLeader".to_string();
        for _ in 0..MAX_RETRIES {
            let mut client = ClusterClient::new(self.channels[idx].clone());
            let req = GetRequest {
                client_id,
                op_id,
                key: key.clone(),
            };
            match client.get(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    if inner.ok {
                        self.leader.store(idx, Ordering::Relaxed);
                        return Ok(inner.found.then_some(inner.value));
                    }
                    last_err = "strata:NotLeader".to_string();
                    idx = self.update_leader(idx, inner.leader_hint);
                }
                Err(status) => {
                    last_err = grpc_error_kind(&status);
                    idx = self.update_leader(idx, 0);
                }
            }
        }
        Err(last_err)
    }

    async fn leader_endpoint(&self) -> Result<String, String> {
        for (idx, channel) in self.channels.iter().enumerate() {
            let mut client = ClusterClient::new(channel.clone());
            if let Ok(resp) = client.status(StatusRequest {}).await
                && resp.into_inner().leader
            {
                self.leader.store(idx, Ordering::Relaxed);
                return Ok(self.endpoints[idx].clone());
            }
        }
        Err("no strata leader found".to_string())
    }

    async fn put_endpoint(
        &self,
        endpoint: &str,
        client_id: u64,
        op_id: u64,
        key: Vec<u8>,
        value: Vec<u8>,
        limit: Duration,
    ) -> Result<(), String> {
        let Some(idx) = self.endpoints.iter().position(|addr| addr == endpoint) else {
            return Err("strata:UnknownEndpoint".to_string());
        };
        let mut client = ClusterClient::new(self.channels[idx].clone());
        let mut req = tonic::Request::new(PutRequest {
            client_id,
            op_id,
            key,
            value,
        });
        req.set_timeout(limit);
        match tokio::time::timeout(limit, client.put(req)).await {
            Ok(Ok(resp)) if resp.get_ref().ok => {
                self.leader.store(idx, Ordering::Relaxed);
                Ok(())
            }
            Ok(Ok(_)) => Err("strata:NotLeader".to_string()),
            Ok(Err(status)) => Err(grpc_error_kind(&status)),
            Err(_) => Err("timeout".to_string()),
        }
    }
}

impl LogDriver for StrataDriver {
    async fn create_topic(&self, topic: &str, partitions: u32) -> Result<(), String> {
        let mut idx = self.leader.load(Ordering::Relaxed) % self.channels.len();
        let mut last_err = "strata:NotLeader".to_string();
        for _ in 0..MAX_RETRIES {
            let mut client = BrokerClient::new(self.channels[idx].clone());
            let req = CreateTopic {
                name: topic.to_string(),
                partitions,
                compact: false,
            };
            match client.create_topic(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    if inner.ok {
                        if inner.error.is_empty() || inner.error.contains("exists") {
                            self.leader.store(idx, Ordering::Relaxed);
                            return Ok(());
                        }
                        return Err(format!("strata:{}", inner.error));
                    }
                    last_err = "strata:NotLeader".to_string();
                    idx = self.update_leader(idx, inner.leader_hint);
                }
                Err(status) => {
                    last_err = grpc_error_kind(&status);
                    idx = self.update_leader(idx, 0);
                }
            }
        }
        Err(last_err)
    }

    async fn produce(
        &self,
        topic: &str,
        partition: u32,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<u64, String> {
        let mut idx = self.leader.load(Ordering::Relaxed) % self.channels.len();
        let mut last_err = "strata:NotLeader".to_string();
        for _ in 0..MAX_RETRIES {
            let mut client = BrokerClient::new(self.channels[idx].clone());
            let req = Produce {
                topic: topic.to_string(),
                partition: Some(partition),
                key: key.clone(),
                values: vec![value.clone()],
            };
            match client.produce(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    if inner.ok && inner.error.is_empty() {
                        self.leader.store(idx, Ordering::Relaxed);
                        return Ok(inner.offset);
                    }
                    if !inner.error.is_empty() {
                        return Err(format!("strata:{}", inner.error));
                    }
                    last_err = "strata:NotLeader".to_string();
                    idx = self.update_leader(idx, inner.leader_hint);
                }
                Err(status) => {
                    last_err = grpc_error_kind(&status);
                    idx = self.update_leader(idx, 0);
                }
            }
        }
        Err(last_err)
    }

    async fn fetch(
        &self,
        topic: &str,
        partition: u32,
        offset: u64,
        max: u32,
    ) -> Result<Vec<(u64, Vec<u8>)>, String> {
        let mut idx = self.leader.load(Ordering::Relaxed) % self.channels.len();
        let mut last_err = "strata:NotLeader".to_string();
        for _ in 0..MAX_RETRIES {
            let mut client = BrokerClient::new(self.channels[idx].clone());
            let req = Fetch {
                topic: topic.to_string(),
                partition,
                offset,
                max,
            };
            match client.fetch(req).await {
                Ok(resp) => {
                    let inner = resp.into_inner();
                    if inner.ok && inner.error.is_empty() {
                        self.leader.store(idx, Ordering::Relaxed);
                        return Ok(inner
                            .records
                            .into_iter()
                            .map(|r| (r.offset, r.value))
                            .collect());
                    }
                    if !inner.error.is_empty() {
                        return Err(format!("strata:{}", inner.error));
                    }
                    last_err = "strata:NotLeader".to_string();
                    idx = self.update_leader(idx, inner.leader_hint);
                }
                Err(status) => {
                    last_err = grpc_error_kind(&status);
                    idx = self.update_leader(idx, 0);
                }
            }
        }
        Err(last_err)
    }
}
