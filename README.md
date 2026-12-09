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

The M8 Linux log rerun compares Strata with Redpanda after fixing snapshot shipping and reusing producer connections.

## Results (Linux, AWS `i4i.xlarge`)

The benchmarks use three nodes and one client in `us-east-2`, NVMe `ext4`, and fsync on commit. Each run measures 60 s after 10 s of warm-up. KV and recovery are from M7. The log rows are from M8. [Benchmarks](BENCHMARKS.md) · [Fairness](docs/design/benchmark-fairness.md)

| workload | Strata | etcd `v3.7.4` | Redpanda `v26.3.1` |
|----------|--------|---------------|--------------------|
| `kv-write` (256 B, 16c / 64c) | [10,589.9](results/m7/strata-kv-write-c16.json) / [20,746.4](results/m7/strata-kv-write-c64.json) ops/s (p99 7.97 / 12.43 ms) | [14,385.8](results/m7/etcd-kv-write-c16.json) / [31,626.5](results/m7/etcd-kv-write-c64.json) ops/s (p99 2.66 / 4.80 ms) | — |
| `kv-read` (256 B, linearizable, 16c / 64c) | [14,355.6](results/m7/strata-kv-read-c16.json) / [20,149.3](results/m7/strata-kv-read-c64.json) ops/s (p99 1.57 / 4.11 ms) | [19,566.9](results/m7/etcd-kv-read-c16.json) / [56,596.8](results/m7/etcd-kv-read-c64.json) ops/s (p99 1.35 / 2.37 ms) | — |
| `log-produce` (1 KiB, 3p, 1c) | [1,297.8](results/m7/strata-log-produce-c1.json) rec/s (p99 1.07 ms) | — | [2,815.5](results/m7/redpanda-log-produce-c1.json) rec/s (p99 0.62 ms) |
| `log-produce` (1 KiB, 3p, 16c) | [10,953.7](results/m7/strata-log-produce-c16.json) rec/s (p99 2.77 ms) | — | [17,741.7](results/m7/redpanda-log-produce-c16.json) rec/s (p99 2.56 ms) |
| `log-produce` (1 KiB, 3p, 64c) | [25,535.5](results/m7/strata-log-produce-c64.json) rec/s (p99 4.33 ms) | — | [46,572.3](results/m7/redpanda-log-produce-c64.json) rec/s (p99 3.32 ms) |
| `log-consume` (1 KiB, 1,000/s) | [1,000.0](results/m7/strata-log-consume.json) rec/s (p99 4.26 ms) | — | [1,000.0](results/m7/redpanda-log-consume.json) rec/s (p99 2.66 ms) |
| `recovery` (20 leader kills, 16c) | [230.6](results/m7/strata-recovery.json) ms median (max 321.7 ms) | [1,466.1](results/m7/etcd-recovery.json) ms median (max 1,881.6 ms) | — |

The M7 simulator run recorded 1,000,000 seeds with zero violations. The log runs reported zero errors (`errors_by_kind` was empty in each JSON). TLA+ checked the Raft safety invariants. Strata lost zero acknowledged writes across 10,000 simulated power-loss runs. [Simulator results](BENCHMARKS.md#million-seed-simulator-run-virtual-time) · [TLA+ model](spec/StrataRaft.tla) · [Power-loss JSON](results/m7/power-loss-0-9999.json)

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

[Bugs the simulator found](docs/bugs-found.md) · [Break-it challenge](docs/challenge.md) · [Public cluster status](http://18.119.114.200/) (read-only 3-node AWS cluster, retires 2027-02-07)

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

- `STRATA_CLIENT_TOKEN` enables a shared bearer token on the client gRPC listener. Use a private or TLS-protected network because Strata serves plaintext gRPC.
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
