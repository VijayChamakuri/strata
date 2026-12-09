use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

const LATENCY_BUCKETS: [f64; 14] = [
    0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct RpcLabels {
    pub rpc: &'static str,
}

fn latency_histogram() -> Histogram {
    Histogram::new(LATENCY_BUCKETS)
}

pub struct Metrics {
    registry: Registry,
    pub term: Gauge,
    pub role: Gauge,
    pub leader_id: Gauge,
    pub commit_index: Gauge,
    pub applied_index: Gauge,
    pub log_bytes: Gauge,
    pub snapshots: Counter,
    pub snapshot_sends: Counter,
    pub snapshot_heartbeats: Counter,
    pub snapshot_ship_duration: Histogram,
    pub snapshot_ship_max_seconds: Gauge<f64, AtomicU64>,
    pub snapshot_ship_max_bytes: Gauge,
    pub leader_changes: Counter,
    pub proposals: Counter,
    pub fsync_duration: Histogram,
    pub client_request_duration: Family<RpcLabels, Histogram, fn() -> Histogram>,
    pub membership_voters: Gauge,
}

impl Metrics {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let term = Gauge::default();
        let role = Gauge::default();
        let leader_id = Gauge::default();
        let commit_index = Gauge::default();
        let applied_index = Gauge::default();
        let log_bytes = Gauge::default();
        let snapshots = Counter::default();
        let snapshot_sends = Counter::default();
        let snapshot_heartbeats = Counter::default();
        let snapshot_ship_duration = latency_histogram();
        let snapshot_ship_max_seconds = Gauge::default();
        let snapshot_ship_max_bytes = Gauge::default();
        let leader_changes = Counter::default();
        let proposals = Counter::default();
        let fsync_duration = latency_histogram();
        let client_request_duration =
            Family::<RpcLabels, Histogram, fn() -> Histogram>::new_with_constructor(
                latency_histogram,
            );
        let membership_voters = Gauge::default();

        registry.register("strata_raft_term", "Current Raft term", term.clone());
        registry.register(
            "strata_raft_role",
            "Current Raft role (0=follower, 1=candidate, 2=leader)",
            role.clone(),
        );
        registry.register(
            "strata_raft_leader_id",
            "Current known leader node id (0 if unknown)",
            leader_id.clone(),
        );
        registry.register(
            "strata_raft_commit_index",
            "Current Raft commit index",
            commit_index.clone(),
        );
        registry.register(
            "strata_raft_applied_index",
            "Current Raft applied index",
            applied_index.clone(),
        );
        registry.register(
            "strata_log_bytes",
            "Raft log size in bytes",
            log_bytes.clone(),
        );
        registry.register(
            "strata_snapshots",
            "Snapshots taken or installed",
            snapshots.clone(),
        );
        registry.register(
            "strata_install_snapshot_sends",
            "InstallSnapshot RPC attempts",
            snapshot_sends.clone(),
        );
        registry.register(
            "strata_snapshot_heartbeats",
            "Raft heartbeats queued while snapshot transfers are in flight",
            snapshot_heartbeats.clone(),
        );
        registry.register(
            "strata_snapshot_ship_duration_seconds",
            "Time spent building partition snapshots for transfer",
            snapshot_ship_duration.clone(),
        );
        registry.register(
            "strata_snapshot_ship_max_seconds",
            "Longest time spent building one partition snapshot for transfer",
            snapshot_ship_max_seconds.clone(),
        );
        registry.register(
            "strata_snapshot_ship_max_bytes",
            "Largest serialized state machine snapshot prepared for transfer",
            snapshot_ship_max_bytes.clone(),
        );
        registry.register(
            "strata_leader_changes",
            "Observed leader changes",
            leader_changes.clone(),
        );
        registry.register(
            "strata_proposals",
            "Client proposals submitted",
            proposals.clone(),
        );
        registry.register(
            "strata_fsync_duration_seconds",
            "Fsync latency in seconds",
            fsync_duration.clone(),
        );
        registry.register(
            "strata_client_request_duration_seconds",
            "Client RPC latency in seconds",
            client_request_duration.clone(),
        );
        registry.register(
            "strata_membership_voters",
            "Committed voter count",
            membership_voters.clone(),
        );

        Self {
            registry,
            term,
            role,
            leader_id,
            commit_index,
            applied_index,
            log_bytes,
            snapshots,
            snapshot_sends,
            snapshot_heartbeats,
            snapshot_ship_duration,
            snapshot_ship_max_seconds,
            snapshot_ship_max_bytes,
            leader_changes,
            proposals,
            fsync_duration,
            client_request_duration,
            membership_voters,
        }
    }

    pub fn observe_rpc(&self, rpc: &'static str, seconds: f64) {
        self.client_request_duration
            .get_or_create(&RpcLabels { rpc })
            .observe(seconds);
    }

    pub fn observe_ship(&self, duration: Duration, bytes: usize) {
        let seconds = duration.as_secs_f64();
        self.snapshot_ship_duration.observe(seconds);
        self.snapshot_ship_max_seconds
            .inner()
            .fetch_max(seconds.to_bits(), Ordering::Relaxed);
        self.snapshot_ship_max_bytes
            .inner()
            .fetch_max(bytes as i64, Ordering::Relaxed);
    }

    pub fn encode(&self) -> String {
        let mut out = String::new();
        let _ = encode(&mut out, &self.registry);
        out
    }
}

pub async fn serve(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    break;
                };
                let metrics = metrics.clone();
                tokio::spawn(async move {
                    let _ = handle(stream, &metrics).await;
                });
            }
        }
    }
}

async fn handle(mut stream: TcpStream, metrics: &Metrics) -> std::io::Result<()> {
    let mut buf = [0u8; 2048];
    let n = stream.read(&mut buf).await?;
    let line = std::str::from_utf8(&buf[..n])
        .unwrap_or("")
        .lines()
        .next()
        .unwrap_or("");
    let path = line.split_whitespace().nth(1).unwrap_or("");
    let (status, content_type, body) = match path {
        "/metrics" => (
            "200 OK",
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
            metrics.encode(),
        ),
        "/healthz" | "/readyz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "not found\n".to_string(),
        ),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ship_metrics_retain_totals_and_independent_maxima() {
        let metrics = Metrics::new();
        metrics.observe_ship(Duration::from_millis(250), 512);
        metrics.observe_ship(Duration::from_millis(125), 1024);
        let encoded = metrics.encode();
        for sample in [
            "strata_snapshot_ship_duration_seconds_count 2",
            "strata_snapshot_ship_duration_seconds_sum 0.375",
            "strata_snapshot_ship_max_seconds 0.25",
            "strata_snapshot_ship_max_bytes 1024",
        ] {
            assert!(encoded.lines().any(|line| line == sample));
        }
    }
}
