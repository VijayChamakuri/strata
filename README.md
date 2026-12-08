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

Status: M0: workspace, seams and health RPC. No results yet.

## Quickstart

```sh
cargo test --workspace
cargo run -p strata-server -- serve
cargo run -p strata-server -- health 127.0.0.1:7101
```

`serve` reads `STRATA_NODE_ID` (default 1) and `STRATA_CLIENT_ADDR` (default 127.0.0.1:7101); see `.env.example`.

## Docs

- [Blueprint](docs/design/blueprint.md)
- [Architecture decisions](docs/adr/)
- [Contributor and agent rules](AGENTS.md)
