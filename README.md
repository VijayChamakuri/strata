# Strata

A Raft-replicated durable log and KV store in Rust, tested by a seed-replayable fault simulator and a linearizability checker.

```mermaid
flowchart LR
    client["Clients: gRPC produce / consume / KV"]
    api["Node API layer: tonic, auth, routing"]
    raft["Raft module: leader, followers, snapshots"]
    log["Log store: segments, CRC, index"]
    sm["State machines: KV, partition logs"]
    net["Transport trait: TCP or simulated"]
    disk["Disk trait: real or faulty"]
    sim["Simulator: virtual time, fault injection"]
    chk["Linearizability checker: histories, seeds"]
    op["K8s operator: StatefulSet, upgrades"]
    obs["Prometheus + traces: latency, elections"]

    client --> api
    api -->|"proposals"| raft
    raft -->|"append + fsync"| log
    raft -->|"RPCs"| net
    log --> disk
    raft -->|"apply"| sm
    sim -->|"replaces"| net
    sim -->|"faults"| disk
    sim -->|"histories"| chk
    op -->|"manages nodes"| api
    api --> obs
```

Status: M7: Linux benchmarks vs etcd and Redpanda, TLA+ spec, 1,000,000-seed run.

## Results (Linux, AWS `i4i.xlarge`)

3-node cluster + 1 client in AWS `us-east-2` (local NVMe `ext4`, fsync on every commit, 60 s measured after 10 s warm-up; full tables, commands and raw JSON in [BENCHMARKS.md](BENCHMARKS.md) and [benchmark-fairness.md](docs/design/benchmark-fairness.md)):

| workload | Strata | etcd `v3.7.4` | Redpanda `v26.3.1` |
|----------|--------|---------------|--------------------|
| `kv-write` (256 B, 16c / 64c) | 10,589.9 / 20,746.4 ops/s (p99 7.97 / 12.43 ms) | 14,385.8 / 31,626.5 ops/s (p99 2.66 / 4.80 ms) | — |
| `kv-read` (256 B, 16c / 64c, linearizable) | 14,355.6 / 20,149.3 ops/s (p99 1.57 / 4.11 ms) | 19,566.9 / 56,596.8 ops/s (p99 1.35 / 2.37 ms) | — |
| `log-produce` (1 KiB, 3p, 16c / 64c) | 59.7 / 460.8 rec/s (p99 280.32 / 203.39 ms) | — | 18,434.7 / 50,129.7 rec/s (p99 1.26 / 3.18 ms) |
| `log-consume` (1 KiB, 1,000/s) | 381.6 rec/s (p50 165.50 / p99 374.53 ms) | — | 810.9 rec/s (p50 1.50 / p99 131.46 ms) |
| `recovery` (20 leader kills, 16c) | 230.6 ms med (max 321.7 ms; 150–300 ms timeout) | 1,466.1 ms med (max 1,881.6 ms; 1,000 ms timeout) | — |

Verification: 1,000,000 simulated seeds with 0 violations (999,990 ok, 10 `topics` checker-budget unknown verified linearizable; `results/m7/seeds-*.json`); 10,000 power-loss runs / 1,721,340 acknowledged writes with 0 lost (`results/m7/power-loss-0-9999.json`); TLA+ TLC checked 1,510,105 distinct states (10,132,723 generated) with 0 errors (`scripts/tlc.sh`). Strata loses to etcd on KV throughput and tail latency and to Redpanda on all log workloads on the M7 build.

## Quickstart

```sh
cargo test --workspace
cargo run -p strata-raftlog-server -- serve
cargo run -p strata-raftlog-server -- health 127.0.0.1:7101
cargo run -p strata-raftlog-server -- append 127.0.0.1:7101 hello
cargo run -p strata-raftlog-server -- read 127.0.0.1:7101 0 10
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile faults --from 0 --count 100 --millis 10000 --out /tmp/strata-seeds.json
```

## Run a 3-node cluster

Run each node in its own terminal. `STRATA_PEER_ADDR` defaults to the node's own entry in `STRATA_PEERS`.

```sh
STRATA_NODE_ID=1 STRATA_CLIENT_ADDR=127.0.0.1:7101 STRATA_DATA_DIR=./data/node-1 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
STRATA_NODE_ID=2 STRATA_CLIENT_ADDR=127.0.0.1:7102 STRATA_DATA_DIR=./data/node-2 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
STRATA_NODE_ID=3 STRATA_CLIENT_ADDR=127.0.0.1:7103 STRATA_DATA_DIR=./data/node-3 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
cargo run -p strata-raftlog-server -- kv put 127.0.0.1:7101 color blue
cargo run -p strata-raftlog-server -- kv get 127.0.0.1:7101 color
cargo run -p strata-raftlog-server -- topic create 127.0.0.1:7101 orders 3 delete
cargo run -p strata-raftlog-server -- produce 127.0.0.1:7101 orders user-7 hello
cargo run -p strata-raftlog-server -- consume 127.0.0.1:7101 billing orders
```

`produce` prints the partition and offset. `consume` joins group `billing`, prints every record the group has not committed yet as `partition offset key value`, commits and leaves. A topic created with `compact` keeps only the newest record per key in closed segments.

A node that is not the leader answers with the leader's id; send the command to that node's client port (`710N`). `strata members ADDR ID=PEER_ADDR,...` changes the voters.

## Replay a seed

Seed 17131 is a real bug the simulator found in M4: a joining node snapshotted an empty membership. It is fixed, and replaying it now passes ([details](seeds/m4/17131.md)):

```sh
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile membership --from 17131 --count 1 --millis 10000 --out /tmp/strata-replay.json
```

M5's real finds are in [seeds/m5](seeds/m5): a torn group-commit batch (`faults` seed 87), a reopened partition log that skipped a sync (`topics` seed 2), voters that never campaigned after restarting from an older snapshot (`membership` seed 8622), a malformed AppendEntries found by the `raft_step` fuzzer, and a segment offset overflow found by the `log_frames` fuzzer.

`serve` reads `STRATA_NODE_ID` (default 1, or `auto` with `STRATA_POD_NAME`), `STRATA_CLIENT_ADDR` (default 127.0.0.1:7101), `STRATA_DATA_DIR` (default ./data/node-1), `STRATA_FSYNC` (always or never, default always), `STRATA_METRICS_ADDR` (default 127.0.0.1:9201-9203 by node id, or `off`), optional `OTEL_EXPORTER_OTLP_ENDPOINT` (off by default), and for cluster mode `STRATA_PEERS`, `STRATA_PEER_ADDR`, `STRATA_CLIENT_SERVICE`, `STRATA_GROUP_COMMIT` (on or off, default on) `STRATA_CATCH_UP_ENTRIES` (log entries the leader always keeps behind each snapshot, default 5000) and `STRATA_MAX_PINNED_ENTRIES` (most entries the leader keeps for a follower that is installing a snapshot, default 1000000); without `STRATA_PEERS` it runs the single-node log. See `.env.example`.

## Run on Kubernetes

Build and load images into kind (`strata-dev`), install the CRD and operator, and create a 3-node `StrataCluster`:

```sh
docker build -t strata:v1 .
docker build --target operator -t strata-operator:local .
kind create cluster --name strata-dev --image kindest/node:v1.37.0
kind load docker-image strata:v1 strata-operator:local --name strata-dev
kubectl apply -f deploy/k8s/crd.yaml -f deploy/k8s/operator.yaml -f deploy/k8s/cluster.yaml
scripts/e2e.sh upgrade
```

Local observability stack (3 nodes, Prometheus on `9093`, Grafana on `3500`, internal Tempo):

```sh
docker compose up -d
```

## Limits

- Snapshot transfers require memory for a complete snapshot on both peers.
- A follower more than `STRATA_CATCH_UP_ENTRIES` (default 5,000) log entries behind receives every partition record in its snapshot. A new leader does not keep the old leader's pinned entries, so a leader change during the transfer can cost the follower another snapshot ([local check](results/m8/log-path-check.json)).
- A follower installs a snapshot on its node loop, so installing a large one can stall it past the election timeout and trigger elections on small machines; there is no PreVote yet.
- Compaction loads a whole partition into memory before rewriting closed segments.
- `strata-log` alone cannot detect a missing middle segment; `strata-raft` refuses a gap on open.

## Docs

- [Benchmarks](BENCHMARKS.md)
- [Benchmark fairness](docs/design/benchmark-fairness.md)
- [Blueprint](docs/design/blueprint.md)
- [Architecture decisions](docs/adr/)
- [Failure modes](docs/design/failure-modes.md)
- [Operations runbook](docs/runbook.md)
- [Contributor and agent rules](AGENTS.md)
