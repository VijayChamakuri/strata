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

Status: M3: fault injection, KV and linearizability checker.

## Quickstart

```sh
cargo test --workspace
cargo run -p strata-server -- serve
cargo run -p strata-server -- health 127.0.0.1:7101
cargo run -p strata-server -- append 127.0.0.1:7101 hello
cargo run -p strata-server -- read 127.0.0.1:7101 0 10
cargo run -p strata-sim --release --example run_seeds -- --profile faults --from 0 --count 100 --millis 10000 --out /tmp/strata-seeds.json
```

## Replay a seed

The simulator has not found a real bug yet. This replays the **injected** commit-without-majority bug, which exists only behind a cargo feature and is never counted as found; seed 0 reports the first violated property:

```sh
cargo run -p strata-sim --release --features strata-raft/injected-commit-without-majority --example run_seeds -- --profile faults --from 0 --count 1 --millis 10000 --out /tmp/strata-replay.json
```

`serve` reads `STRATA_NODE_ID` (default 1), `STRATA_CLIENT_ADDR` (default 127.0.0.1:7101), `STRATA_DATA_DIR` (default ./data/node-1) and `STRATA_FSYNC` (always or never, default always); see `.env.example`.

## Docs

- [Blueprint](docs/design/blueprint.md)
- [Architecture decisions](docs/adr/)
- [Failure modes](docs/design/failure-modes.md)
- [Contributor and agent rules](AGENTS.md)
