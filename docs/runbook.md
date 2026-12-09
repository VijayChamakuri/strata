# Strata Operations Runbook

## 1. Install on Kubernetes

Build and load the container images (for kind, cluster name `strata-dev`):

```sh
docker build -t strata:v1 .
docker build --target operator -t strata-operator:local .
kind load docker-image strata:v1 strata-operator:local --name strata-dev
```

Install the CRD, RBAC, operator and a 3-node `StrataCluster`:

```sh
kubectl apply -f deploy/k8s/crd.yaml
kubectl apply -f deploy/k8s/operator.yaml
kubectl rollout status deploy/strata-operator --timeout=120s
kubectl apply -f deploy/k8s/cluster.yaml
```

Verify the cluster reaches `Ready`:

```sh
kubectl get stratacluster strata
kubectl get pods -l strata.io/cluster=strata
```

Expected status: `phase: Ready`, `readyReplicas: 3`, and a non-empty `currentLeader`.

## 2. Rolling upgrade

Tag or push the new Strata image (e.g. `strata:v2`) and patch `spec.image`:

```sh
kubectl patch stratacluster strata --type=merge -p '{"spec":{"image":"strata:v2"}}'
kubectl get stratacluster strata -w
```

The operator updates the StatefulSet pod template (`OnDelete` strategy) and restarts one pod at a time: followers first, leader last. It waits after each restart until the pod is `Ready`, a leader is elected, and the pod has applied up to the leader's commit index.

To roll back, patch `spec.image` back to the previous tag; the operator performs the same follower-first, leader-last rollout.

## 3. Scale up and scale down

Scale from 3 to 5 voters:

```sh
kubectl patch stratacluster strata --type=merge -p '{"spec":{"replicas":5}}'
```

The operator adds one pod at a time, waits for it to be `Ready`, adds it via `ChangeMembership`, and waits for catch-up before adding the next pod.

Scale back from 5 to 3 voters:

```sh
kubectl patch stratacluster strata --type=merge -p '{"spec":{"replicas":3}}'
```

The operator removes the highest-ordinal voter from Raft membership first, then decrements StatefulSet replicas. The StatefulSet deletes the scaled-down pod's PVC (`whenScaled: Delete`). The operator will never scale below 3 voters.

## 4. Node replacement (lost volume)

If a pod's PersistentVolumeClaim is lost or corrupt (for example `data-strata-2`):

```sh
kubectl delete pvc data-strata-2 --wait=false
kubectl delete pod strata-2
```

When `strata-2` restarts on an empty `/data` volume, it probes the live cluster via `STRATA_CLIENT_SERVICE` and peer client ports, picks a fresh node id (never reusing the lost member's id), writes `/data/node-id`, and starts with an empty voter set. The operator detects the new id at `strata-2`'s peer address and replaces the old voter via joint-consensus `ChangeMembership`. The leader then replicates or installs a snapshot to the new member.

Verify the new node id and cluster readiness:

```sh
kubectl exec deploy/strata-operator -- /usr/local/bin/strata-operator pod-id strata-2.strata-peers.default.svc.cluster.local:7101
kubectl get stratacluster strata
```

## 5. Restore from a lost majority

If a majority of voters permanently lose their data volumes (for example 2 of 3 PVCs are gone), Raft cannot elect a leader or commit a membership change without manual intervention because quorum is lost.

1. Stop client writes and scale down the operator so it does not reconcile while recovering:
   ```sh
   kubectl scale deploy/strata-operator --replicas=0
   ```
2. Inspect surviving pods and PVCs (`kubectl get pvc`, `kubectl logs strata-0`) to confirm whether one surviving volume holds intact data. Copy the surviving `/data` directory off-cluster as a backup before making destructive changes.
3. Because Strata stores membership inside the Raft log and snapshot (no unsafe force-new-cluster override exists), restore by deleting the failed `StrataCluster` and stale PVCs, creating a fresh 3-node `StrataCluster`, and replaying application data from your backup or upstream source:
   ```sh
   kubectl delete stratacluster strata
   kubectl delete pvc -l strata.io/cluster=strata
   kubectl scale deploy/strata-operator --replicas=1
   kubectl apply -f deploy/k8s/cluster.yaml
   ```
4. Wait for `phase: Ready` and `readyReplicas: 3`, then restore keys/topics via `strata kv put` / `strata produce` and resume client traffic.

## 6. Reading the observability dashboard

Start the local stack:

```sh
docker compose up -d
```

- Grafana: `http://localhost:3500` (anonymous Admin enabled; opens directly to the **Strata Cluster** dashboard).
- Prometheus: `http://localhost:9093` (scrapes `strata-1:9201`, `strata-2:9201`, `strata-3:9201`).
- Tempo: internal on the Compose network (`http://tempo:3200`), queried from Grafana **Explore** (select the **Tempo** datasource) to inspect per-RPC traces (`put`/`get` -> `raft.propose` -> `raft.commit` -> `raft.apply` / `raft.read_index`).

Dashboard panels:

| Panel | Metric(s) | Healthy baseline |
|-------|-----------|------------------|
| Leader ID | `max(strata_raft_leader_id)` | Single non-zero node id, stable |
| Raft Term | `max(strata_raft_term)` | Flat during steady state; increments only on elections |
| Voters | `max(strata_membership_voters)` | Matches desired replica count (3 or 5) |
| Leader Changes | `max(strata_leader_changes_total)` | Flat in steady state |
| Commit Rate | `rate(strata_raft_commit_index[1m])` | Tracks write throughput; all nodes match |
| Client Request Latency p50/p99 | `strata_client_request_duration_seconds_bucket` | p50 a few ms, p99 well below client retry timeout (5 s) |
| Fsync Latency p50/p99 | `strata_fsync_duration_seconds_bucket` | Single-digit ms on local SSD |
| Snapshots & Leader Changes | `strata_snapshots_total`, `strata_leader_changes_total` | Snapshots rise every 1000 applied entries |

## 7. Common alerts and actions

| Alert condition | PromQL signal | Likely cause | Action |
|-----------------|---------------|--------------|--------|
| No leader | `max(strata_raft_leader_id) == 0` for > 10s | Majority of pods down or partitioned | Check `kubectl get pods -l strata.io/cluster=strata` and node network; restore at least a majority of pods. If a majority lost volumes permanently, follow Section 5. |
| Frequent leader elections | `increase(strata_leader_changes_total[5m]) > 3` | Network jitter/delay near election timeout (150–300 ms), CPU starvation or slow fsync | Check `strata_fsync_duration_seconds` and pod CPU/network latency; inspect node disk I/O and remove noisy neighbors or move the slow pod's PVC. |
| Follower commit/applied lag | `max(strata_raft_commit_index) - min(strata_raft_applied_index) > 500` | Lagging or partitioned follower, or snapshot transfer exceeding 4 MiB gRPC limit | Check pod logs (`kubectl logs strata-<n>`); verify peer connectivity on port 7111. If InstallSnapshot exceeds 4 MiB on a topic-heavy cluster, compact topics or reduce partition payload size. |
| High fsync latency | `histogram_quantile(0.99, sum by (le, instance) (rate(strata_fsync_duration_seconds_bucket[5m]))) > 0.1` | Saturated or degraded storage volume | Identify the affected `instance`, check underlying disk/PVC health, and replace the node on a healthy volume if storage is failing (Section 4). |
| High client RPC latency | `histogram_quantile(0.99, sum by (le, rpc) (rate(strata_client_request_duration_seconds_bucket[5m]))) > 0.5` | Slow fsync, network delay, or clients hitting followers repeatedly | Check fsync latency and leader stability; verify clients reconnect to the client Service on `not_leader` responses. |
| Membership below desired | `max(strata_membership_voters) < 3` | Stuck membership change or failed operator reconcile | Inspect `kubectl logs deploy/strata-operator` and `kubectl get stratacluster strata -o yaml`. |
| Unbounded Raft log growth | `strata_log_bytes` growing without `strata_snapshots_total` advancing | Applied index stalled or snapshot disk write failing | Check PVC free space (`df -h /data`) and node stderr logs for disk errors. |
