# Strata

Raft-replicated durable log and KV store in Rust with a deterministic single-seed fault simulator and linearizability checker.

- **Leader-kill recovery (AWS):** Strata median **230.6 ms** ([`results/m7/strata-recovery.json`](results/m7/strata-recovery.json)) over `n = 20` leader SIGKILLs under 16-client `kv-write` load (256 B values) on four AWS `i4i.xlarge` instances (`us-east-2`, 3 server nodes + 1 client, Intel Xeon 8375C, local NVMe `ext4`, fsync on commit), running on [`RaftConfig`](crates/strata-raft/src/lib.rs#L43-L57) defaults (heartbeat 50 ms, election timeout 150-300 ms).
- **Deterministic simulation (virtual time):** **1,000,000** simulated seeds with **0** linearizability violations (`400,000` `faults`, `300,000` `membership`, `300,000` `topics`; `10,000` virtual ms per run; `999,990` checker ok, `0` violations, `10` budget-limited unknown on `topics`; 13 JSON files in [`results/m7/`](results/m7/), itemized in [`BENCHMARKS.md`](BENCHMARKS.md#million-seed-simulator-run-virtual-time)), and **13** real bugs found and fixed ([`docs/bugs-found.md`](docs/bugs-found.md)).
- **Simulated power-loss durability (virtual time):** **1,721,340** acknowledged writes with **0** lost and **0** recovery errors across `n = 10,000` runs (`67,735` power losses including `10,000` full-cluster cuts, `torn_writes=true`, `fsync_lies=false`; [`results/m7/power-loss-0-9999.json`](results/m7/power-loss-0-9999.json)).

## Install and Quickstart

```sh
cargo install strata-raftlog-server   # installs the strata binary
```

Start a single-node server and run basic commands:

```sh
strata serve
strata health 127.0.0.1:7101
strata append 127.0.0.1:7101 hello
strata read 127.0.0.1:7101 0 10
```

Or run from a local checkout (Rust toolchain pinned in [`rust-toolchain.toml`](rust-toolchain.toml)):

```sh
cargo test --workspace
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile faults --from 0 --count 100 --millis 10000 --out /tmp/strata-seeds.json
```

Replay [seed 17131](seeds/m4/17131.md) (joining node snapshotting an empty membership; fixed and passing):

```sh
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile membership --from 17131 --count 1 --millis 10000 --out /tmp/strata-replay.json
```

Container image: `docker pull ghcr.io/vijaychamakuri/strata:v0.1.0`. Live demo: [Public cluster status](http://18.119.114.200/) (read-only 3-node AWS cluster, retires `2027-02-07`). For 3-node clusters, `STRATA_*` environment variables, Kubernetes (`kind`), and Compose observability, see [docs/usage.md](docs/usage.md).

## AWS Benchmarks (Linux, `i4i.xlarge`, `us-east-2`)

Four AWS `i4i.xlarge` instances (3 server nodes + 1 client; Intel Xeon 8375C, 1×937 GB local NVMe `ext4`, Linux `7.0.0-1021-aws`), fsync on commit (`STRATA_FSYNC=always`, `STRATA_GROUP_COMMIT=on`), 10 s warm-up and 60 s measured per run. [Benchmarks](BENCHMARKS.md) · [Fairness](docs/design/benchmark-fairness.md)

| workload | Strata (AWS) | baseline / notes |
|----------|--------------|------------------|
| `recovery` (`n = 20` leader kills, 16c, 256 B) | [230.6 ms](results/m7/strata-recovery.json) median (min 182.9, max 321.7 ms; defaults: heartbeat 50 ms, election timeout 150-300 ms) | etcd `v3.7.4` on its [defaults](https://github.com/etcd-io/etcd/blob/v3.7.4/server/embed/config.go#L533-L534) (heartbeat 100 ms, election timeout 1,000-2,000 ms; [`scripts/m7-cloud.sh`](scripts/m7-cloud.sh)): [1,466.1 ms](results/m7/etcd-recovery.json) median (min 1,056.4, max 1,881.6 ms) |
| `kv-write` (256 B, 16c / 64c) | [10,589.9](results/m7/strata-kv-write-c16.json) / [20,746.4](results/m7/strata-kv-write-c64.json) ops/s (p99 7.97 / 12.43 ms) | 0 errors |
| `kv-read` (256 B, linearizable, 16c / 64c) | [14,355.6](results/m7/strata-kv-read-c16.json) / [20,149.3](results/m7/strata-kv-read-c64.json) ops/s (p99 1.57 / 4.11 ms) | 0 errors |
| `log-produce` (1 KiB, 3p, 1c / 16c / 64c) | [1,297.8](results/m7/strata-log-produce-c1.json) / [10,953.7](results/m7/strata-log-produce-c16.json) / [25,535.5](results/m7/strata-log-produce-c64.json) rec/s (p99 1.07 / 2.77 / 4.33 ms) | 0 errors |
| `log-consume` (1 KiB, 3p, 1,000/s, 16c) | [1,000.0](results/m7/strata-log-consume.json) rec/s (p99 4.26 ms) | 0 produce / 0 consume errors |

In `recovery`, most of the gap comes from those timeout settings, so this compares each system's defaults, not election speed at equal settings. Safety invariants are also model-checked in [TLA+](spec/StrataRaft.tla). Mac numbers in [BENCHMARKS.md](BENCHMARKS.md) are dev-only and not comparable to AWS Linux results.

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

## Reproduce the AWS benchmarks

Run `scripts/m7-cost.sh` to price the AWS setup live, then `STRATA_M7_MAX_USD=8 scripts/m7-cloud.sh` to provision the four `i4i.xlarge` instances, execute the suite, and destroy all resources on exit. This spends real AWS money and aborts before apply if the projection exceeds the cap. Full methodology, hardware details, and JSON outputs are in [BENCHMARKS.md](BENCHMARKS.md).

## Docs

[Usage](docs/usage.md) · [Benchmarks](BENCHMARKS.md) · [Benchmark fairness](docs/design/benchmark-fairness.md) · [Bugs found](docs/bugs-found.md) · [Break-it challenge](docs/challenge.md) · [Blueprint](docs/design/blueprint.md) · [ADRs](docs/adr/) · [Failure modes](docs/design/failure-modes.md) · [Operations runbook](docs/runbook.md) · [TLA+ model](spec/StrataRaft.tla) · [Contributor rules](CONTRIBUTING.md)

## License

[MIT](LICENSE)
