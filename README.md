# Strata

Strata is a Raft-replicated durable log and KV store in Rust. Every failure replays deterministically from a single seed through an in-process fault simulator and a linearizability checker. Testing has found and fixed [13 real bugs](docs/bugs-found.md), verified [1,000,000 simulated schedules with 0 violations](BENCHMARKS.md#million-seed-simulator-run-virtual-time), and lost [0 of 1,721,340 acknowledged writes across 10,000 simulated power-loss runs](results/m7/power-loss-0-9999.json).

## Install

```sh
cargo install strata-raftlog-server --version 0.1.0   # installs the strata binary
docker pull ghcr.io/vijaychamakuri/strata:v0.1.0
```

## Results (Linux, AWS `i4i.xlarge`)

Three server nodes and one client in `us-east-2` on NVMe `ext4` with fsync on commit; each run measures 60 s after 10 s of warm-up. [Benchmarks](BENCHMARKS.md) · [Fairness](docs/design/benchmark-fairness.md)

| workload | Strata | etcd `v3.7.4` | Redpanda `v26.3.1` |
|----------|--------|---------------|--------------------|
| `kv-write` (256 B, 16c / 64c) | [10,589.9](results/m7/strata-kv-write-c16.json) / [20,746.4](results/m7/strata-kv-write-c64.json) ops/s (p99 7.97 / 12.43 ms) | [14,385.8](results/m7/etcd-kv-write-c16.json) / [31,626.5](results/m7/etcd-kv-write-c64.json) ops/s (p99 2.66 / 4.80 ms) | — |
| `kv-read` (256 B, linearizable, 16c / 64c) | [14,355.6](results/m7/strata-kv-read-c16.json) / [20,149.3](results/m7/strata-kv-read-c64.json) ops/s (p99 1.57 / 4.11 ms) | [19,566.9](results/m7/etcd-kv-read-c16.json) / [56,596.8](results/m7/etcd-kv-read-c64.json) ops/s (p99 1.35 / 2.37 ms) | — |
| `log-produce` (1 KiB, 3p, 1c) | [1,297.8](results/m7/strata-log-produce-c1.json) rec/s (p99 1.07 ms) | — | [2,815.5](results/m7/redpanda-log-produce-c1.json) rec/s (p99 0.62 ms) |
| `log-produce` (1 KiB, 3p, 16c) | [10,953.7](results/m7/strata-log-produce-c16.json) rec/s (p99 2.77 ms) | — | [17,741.7](results/m7/redpanda-log-produce-c16.json) rec/s (p99 2.56 ms) |
| `log-produce` (1 KiB, 3p, 64c) | [25,535.5](results/m7/strata-log-produce-c64.json) rec/s (p99 4.33 ms) | — | [46,572.3](results/m7/redpanda-log-produce-c64.json) rec/s (p99 3.32 ms) |
| `log-consume` (1 KiB, 1,000/s) | [1,000.0](results/m7/strata-log-consume.json) rec/s (p99 4.26 ms) | — | [1,000.0](results/m7/redpanda-log-consume.json) rec/s (p99 2.66 ms) |
| `recovery` (20 leader kills, 16c) | [230.6](results/m7/strata-recovery.json) ms median (max 321.7 ms) | [1,466.1](results/m7/etcd-recovery.json) ms median (max 1,881.6 ms) | — |

Log runs recorded zero errors (`errors_by_kind` is empty in each JSON). Safety invariants are also checked in [TLA+](spec/StrataRaft.tla).

## Architecture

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

**How correctness works:**
- **Deterministic core behind clock, network, and disk traits** — consensus and storage avoid I/O, threads, wall clocks, and OS randomness ([ADR 0001](docs/adr/0001-stack-layout-determinism.md)).
- **Raft with joint consensus and ReadIndex** — single-leader replication, chunked snapshots, safe membership changes, and quorum-verified reads ([ADR 0004](docs/adr/0004-raft-core.md), [ADR 0006](docs/adr/0006-snapshots-membership-reads-transport.md)).
- **Fault injection and linearizability checking from one seed** — partitions, drops, crashes, and torn writes replay identically through a history checker ([ADR 0005](docs/adr/0005-faults-and-checking.md)).
- **Client bearer token on gRPC** — `STRATA_CLIENT_TOKEN` authenticates client RPCs while peer and metrics listeners stay separate; use a private or TLS network because gRPC is plaintext ([ADR 0010](docs/adr/0010-client-token.md)).

## Quickstart

Prerequisites: Rust toolchain pinned in [`rust-toolchain.toml`](rust-toolchain.toml); Docker only for Compose or kind.

```sh
cargo test --workspace
cargo run -p strata-raftlog-server -- serve
cargo run -p strata-raftlog-server -- health 127.0.0.1:7101
cargo run -p strata-raftlog-server -- append 127.0.0.1:7101 hello
cargo run -p strata-raftlog-server -- read 127.0.0.1:7101 0 10
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile faults --from 0 --count 100 --millis 10000 --out /tmp/strata-seeds.json
```

Replay [seed 17131](seeds/m4/17131.md) (a real bug where a joining node snapshotted an empty membership; fixed and passing):

```sh
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile membership --from 17131 --count 1 --millis 10000 --out /tmp/strata-replay.json
```

For 3-node clusters, `STRATA_*` environment variables, Kubernetes (`kind`), and Compose observability, see [docs/usage.md](docs/usage.md).

## Reproduce the benchmarks

Run `scripts/m7-cost.sh` to price the AWS setup live, then `STRATA_M7_MAX_USD=8 scripts/m7-cloud.sh` to provision the four `i4i.xlarge` instances, execute the suite, and destroy all resources on exit. This spends real AWS money and aborts before apply if the projection exceeds the cap. Full methodology, hardware details, and JSON outputs are in [BENCHMARKS.md](BENCHMARKS.md).

## Status

| Milestone | Built |
|-----------|-------|
| M0 | Workspace layout, determinism rules, CI |
| M1 | Segmented durable log, CRC32C, crash recovery, gRPC append/read |
| M2 | 3-node Raft election and replication in deterministic simulator |
| M3 | Fault injection, KV state machine, linearizability checker |
| M4 | Snapshots, joint consensus, ReadIndex reads, real TCP + gRPC |
| M5 | Partitioned topics, consumer groups, offsets, group commit, compaction |
| M6 | Kubernetes operator, kind e2e upgrades, Chaos Mesh, metrics, tracing |
| M7 | Linux benchmarks vs etcd and Redpanda, TLA+ spec, [1,000,000-seed run](BENCHMARKS.md#million-seed-simulator-run-virtual-time) |
| M8 | Off-loop chunked snapshots, client auth, bug write-up, break-it challenge, crates/image release |

Current release: `v0.1.0` · [Public cluster status](http://18.119.114.200/) (read-only 3-node AWS cluster, retires `2027-02-07`).

## Limits

- `STRATA_CLIENT_TOKEN` enables a shared bearer token on the client gRPC listener. Use a private or TLS-protected network because Strata serves plaintext gRPC.
- Snapshot transfers require memory for a complete snapshot on both peers.
- A follower more than `STRATA_CATCH_UP_ENTRIES` (default 5,000) log entries behind receives every partition record in its snapshot. A new leader does not keep the old leader's pinned entries, so a leader change during the transfer can cost the follower another snapshot ([local check](results/m8/log-path-check.json)).
- A follower installs a snapshot on its node loop, so installing a large one can stall it past the election timeout and trigger elections on small machines; there is no PreVote yet.
- Compaction loads a whole partition into memory before rewriting closed segments.
- `strata-raftlog-log` alone cannot detect a missing middle segment; `strata-raftlog-raft` refuses a gap on open.

## Docs

[Usage](docs/usage.md) · [Benchmarks](BENCHMARKS.md) · [Benchmark fairness](docs/design/benchmark-fairness.md) · [Bugs found](docs/bugs-found.md) · [Break-it challenge](docs/challenge.md) · [Blueprint](docs/design/blueprint.md) · [ADRs](docs/adr/) · [Failure modes](docs/design/failure-modes.md) · [Operations runbook](docs/runbook.md) · [TLA+ model](spec/StrataRaft.tla) · [Contributor rules](AGENTS.md)

## License

[MIT](LICENSE), Copyright 2026 Vijay Chamakuri.
