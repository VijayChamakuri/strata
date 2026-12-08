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

Status: M2: 3-node Raft in the deterministic simulator.

## Quickstart

```sh
cargo test --workspace
cargo run -p strata-server -- serve
cargo run -p strata-server -- health 127.0.0.1:7101
cargo run -p strata-server -- append 127.0.0.1:7101 hello
cargo run -p strata-server -- read 127.0.0.1:7101 0 10
cargo run -p strata-sim --release --example run_seeds -- --from 0 --count 100 --millis 5000 --out /tmp/strata-seeds.json
```

`serve` reads `STRATA_NODE_ID` (default 1), `STRATA_CLIENT_ADDR` (default 127.0.0.1:7101), `STRATA_DATA_DIR` (default ./data/node-1) and `STRATA_FSYNC` (always or never, default always); see `.env.example`.

## Docs

- [Blueprint](docs/design/blueprint.md)
- [Architecture decisions](docs/adr/)
- [Contributor and agent rules](AGENTS.md)
