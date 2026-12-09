# ADR 0008: Kubernetes operator, observability and chaos testing

Status: accepted. Extends ADR 0001 (layout and ports), ADR 0006 (membership and transport) and ADR 0007 (topics and group commit).

## Versions

All crates and tools were confirmed against crates.io and upstream releases:

- Operator: `kube 5.3.0`, `k8s-openapi 0.29.0` (`v1_37`, `schemars`), `schemars 1.2.3`.
- Metrics and tracing: `prometheus-client 0.26.0`, `opentelemetry 0.33.1`, `opentelemetry_sdk 0.33.1`, `opentelemetry-otlp 0.33.1` (`grpc-tonic`).
- Local and CI tooling: `kind v0.33.0` (`kindest/node:v1.37.0`), `kubectl v1.37.3`, `helm v4.3.3`, `Chaos Mesh v2.8.9` (officially supports Kubernetes 1.35, 1.36 and 1.37).
- Chaos Mesh v2.8.9's `arm64` `chaos-daemon` image still packages an `amd64` `toda` v0.3.0 binary (fixed on Chaos Mesh `master` with `toda` v0.5.0). On `arm64`, `scripts/chaos.sh` layers the official `chaos-mesh/toda` v0.5.0 `arm64` binary (SHA256-verified) onto `chaos-daemon:v2.8.9`.

## Custom resource and reconcile loop

`crates/strata-operator` defines `StrataCluster` (`strata.io/v1alpha1`, shortname `sc`):

- Spec: `replicas` (minimum 3 enforced), `image`, `storageSize`, optional `resources`.
- Status: `phase`, `readyReplicas`, `currentLeader`, `observedGeneration`.

Reconcile decisions live in a pure function `reconcile::decide(&ClusterState) -> Plan`, unit-tested against fake cluster states. The `kube` controller shell creates and maintains:

- Headless Service `<name>-peers` (`publishNotReadyAddresses: true`, ports 7111, 7101, 9201).
- Client Service `<name>` (ClusterIP, ports 7101, 9201).
- `PodDisruptionBudget` `<name>` (`maxUnavailable: 1`).
- `StatefulSet` `<name>` with one PVC per pod (`data`, mounted at `/data`, `whenScaled: Delete`, `whenDeleted: Retain`), non-root `securityContext` (UID/GID/fsGroup 65532), HTTP probes on `/readyz` and `/healthz` (port 9201), and `podManagementPolicy: Parallel`.

## Rolling upgrade order and readiness checks

The StatefulSet uses `updateStrategy: OnDelete` rather than `RollingUpdate` with `partition`: Kubernetes `RollingUpdate.partition` restarts pods strictly in reverse ordinal order and would upgrade a high-ordinal leader before lower-ordinal followers without a leadership transfer RPC. With `OnDelete`, the operator updates the pod template image and deletes one outdated pod at a time—followers first (descending ordinal), leader last—only when a leader exists, no membership change is joint, no pod is terminating, every current voter is ready, and every voter has `applied >= leader.commit`. Followers lagging behind a `leader.commit` sampled later in the same pass are re-polled once so continuous write load does not stall catch-up checks. No leadership transfer RPC was added because rolling upgrade achieved 0 failed writes within the 5-second retry budget without it.

## Scale and node replacement

- Scale up: add one pod (`StatefulSet.spec.replicas + 1`), wait until it is Ready, add it via `ChangeMembership`, and wait for it to catch up before adding another.
- Scale down: remove the highest-ordinal pod from Raft voters via `ChangeMembership` first, then decrement `StatefulSet.spec.replicas`. The operator refuses to drop below 3 voters.
- Node replacement: StatefulSet pods run with `STRATA_NODE_ID=auto`, `STRATA_POD_NAME`, `STRATA_PEERS` (bootstrap peers 1-3) and `STRATA_CLIENT_SERVICE`. On first boot a node atomically writes `<data_dir>/node-id`. On restart it reloads that file. If `<data_dir>/node-id` is missing (new or deleted PVC) and any probed peer or the client Service reports `commit > 0`, the node picks a fresh id above all seen voter ids (`((max_id / 100) + 1) * 100 + ordinal + 1`) and starts with empty voters instead of claiming an old identity with an empty log. `PeerMessage.to` drops messages aimed at a retired id on the same DNS name. The operator detects the new id at an existing voter's peer address and replaces the old voter via joint-consensus `ChangeMembership`.

## Metrics and tracing

- Metrics (`crates/strata-server/src/metrics.rs`): served as OpenMetrics text on `GET /metrics` (plus `GET /healthz` and `GET /readyz`) on `STRATA_METRICS_ADDR` (default `127.0.0.1:9201`–`9203` by node id, `off` to disable): `strata_raft_term`, `strata_raft_role`, `strata_raft_leader_id`, `strata_raft_commit_index`, `strata_raft_applied_index`, `strata_log_bytes`, `strata_snapshots_total`, `strata_leader_changes_total`, `strata_proposals_total`, `strata_fsync_duration_seconds`, `strata_client_request_duration_seconds` (by `rpc`), and `strata_membership_voters`.
- Tracing (`crates/strata-server/src/trace.rs`): OpenTelemetry spans wrap each client RPC and child spans `raft.propose`, `raft.commit`, `raft.apply` (and `raft.read_index` for reads). Export over OTLP gRPC is enabled only when `OTEL_EXPORTER_OTLP_ENDPOINT` is non-empty; it is off by default and in CI.

## Ports and observability stack

`docker-compose.yml` (`name: strata`) runs 3 Strata nodes, Prometheus, Tempo and Grafana on ADR 0001 ports bound to `127.0.0.1`: client `7101`–`7103`, metrics `9201`–`9203`, Prometheus `9093`, Grafana `3500`, and Tempo on the Compose network only (no host port). Every host port is overridable from `.env` and listed in `.env.example`. Grafana provisions Prometheus, Tempo and one Strata dashboard from `deploy/observability/`.

## Why Chaos Mesh runs locally only

Chaos Mesh requires a privileged `chaos-daemon` mounting the host containerd socket, manipulating pod network namespaces with `tc`/`iptables`, and mounting FUSE via `/dev/fuse` (`toda`), and the five scenarios run 5 minutes each (25+ minutes total). CI runs `scripts/e2e.sh all` on `ubuntu-latest` kind instead (upgrade, scale 3→5→3 and PVC-loss replacement), while `scripts/chaos.sh` runs locally against kind.
