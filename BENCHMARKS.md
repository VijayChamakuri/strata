# Benchmarks

M1–M6 host benchmarks are macOS development checks on an Apple M2 MacBook Air; they stay in their own labeled sections and are not comparable to Linux results. Simulator runs use virtual time and are machine-independent. M7 holds the Linux cloud benchmarks against etcd and Redpanda on identical AWS hardware. Each row is copied from the JSON file named in it, which holds the command, git SHA, environment, settings and raw measurements.

## M1: single-node append (`Log<FsDisk>`)

| fsync | value size | records | appends/s | p50 (µs) | p99 (µs) | JSON |
|-------|-----------:|--------:|----------:|---------:|---------:|------|
| always | 1024 B | 2,000 | 333.8 | 3000.250 | 4789.209 | [results/m1/append-always-mac.json](results/m1/append-always-mac.json) |
| never | 1024 B | 100,000 | 382,318.8 | 1.833 | 6.125 | [results/m1/append-never-mac.json](results/m1/append-never-mac.json) |

Commands:

```sh
cargo run -p strata-log --release --example append_bench -- --records 2000 --value-bytes 1024 --fsync always --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-always-mac.json
cargo run -p strata-log --release --example append_bench -- --records 100000 --value-bytes 1024 --fsync never --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-never-mac.json
```

One client, one appender thread, no batching. `fsync always` on macOS issues `F_FULLFSYNC` per append. `fsync never` is not durable and exists only to show the cost of the write path without syncs.

## M2: 3-node Raft in the deterministic simulator

These are virtual-time results. Each run is fully determined by its seed, so the numbers do not depend on the machine; the JSON still records OS and architecture.

| seeds | virtual ms per run | proposals per run | runs | violations | first leader min / median / p99 / max (virtual ms) | JSON |
|-------|-------------------:|------------------:|-----:|-----------:|---------------------------------------------------:|------|
| 0-9999 | 5000 | 20 | 10,000 | 0 | 152 / 207 / 424 / 685 | [results/m2/seeds-0-9999.json](results/m2/seeds-0-9999.json) |

Command:

```sh
cargo run -p strata-sim --release --example run_seeds -- --from 0 --count 10000 --millis 5000 --out results/m2/seeds-0-9999.json
```

Faults in this run are message delay only (1-30 ms per message). Drops, partitions, crashes and disk faults arrive in M3.

## M3: fault profiles, KV clients and linearizability checking

These are virtual-time results: each run is fully determined by its seed and profile. Three clients run puts and gets on three keys through Raft, and every run's history goes through the linearizability checker. Profiles are described in [ADR 0005](docs/adr/0005-faults-and-checking.md).

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | dropped / duplicated messages | ops completed / indeterminate | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|------------------------------:|------------------------------:|------|
| delay | 0-9999 | 5000 | 10,000 | 0 | 10,000 / 0 / 0 | 0 | 0 | 0 / 0 | 2,803,571 / 75 | [results/m3/delay-0-9999.json](results/m3/delay-0-9999.json) |
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,097 | 31,768 | 4,188,634 / 426,625 | 4,577,822 / 133,455 | [results/m3/faults-0-9999.json](results/m3/faults-0-9999.json) |
| fsync-lies | 0-999 | 10000 | 1,000 | 14 (expected under a lying disk) | 986 / 0 / 0 | 3,523 | 3,161 | 422,058 / 44,787 | 458,633 / 13,141 | [results/m3/fsync-lies-0-999.json](results/m3/fsync-lies-0-999.json) |

Commands:

```sh
cargo run -p strata-sim --release --example run_seeds -- --profile delay --from 0 --count 10000 --millis 5000 --out results/m3/delay-0-9999.json
cargo run -p strata-sim --release --example run_seeds -- --profile faults --from 0 --count 10000 --millis 10000 --out results/m3/faults-0-9999.json
cargo run -p strata-sim --release --example run_seeds -- --profile fsync-lies --from 0 --count 1000 --millis 10000 --out results/m3/fsync-lies-0-999.json
```

- The `delay` profile reproduces the M2 run: 0 violations, and first leader at min 152, median 207, p99 424, max 685 virtual ms. Its 75 indeterminate ops were issued before the first leader existed and timed out.
- The 14 `fsync-lies` violations (1.4% of runs) are 6 nodes that could not reopen their log, 6 runs where a node never caught up, and 2 runs where nodes applied different entries at one index. Raft assumes acknowledged syncs are durable, so these are expected and are not counted as bugs. See [failure modes](docs/design/failure-modes.md).

## M4: snapshots, membership change, read-index reads, real transport

### Simulator (virtual time)

Each run is fully determined by its seed and profile. These numbers do not match M3: read-index gets, client retries, snapshots and the new bootstrap config entry change every schedule.

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | snapshots / InstallSnapshot sent | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------:|---------------------------------------:|------|
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,141 | 31,910 | 0 | 122,347 / 1,328,829 | 4,669,738 / 75,127 / 1,811,080 | [results/m4/faults-0-9999.json](results/m4/faults-0-9999.json) |
| membership | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,790 | 31,691 | 35,067 | 159,444 / 1,082,252 | 4,818,742 / 73,295 / 1,723,443 | [results/m4/membership-0-9999.json](results/m4/membership-0-9999.json) |

Failed ops were rejected by every node they reached (not-leader answers), never entered a log, and are left out of the history.

```sh
cargo run -p strata-sim --release --example run_seeds -- --profile faults --from 0 --count 10000 --millis 10000 --out results/m4/faults-0-9999.json
cargo run -p strata-sim --release --example run_seeds -- --profile membership --from 0 --count 10000 --millis 10000 --out results/m4/membership-0-9999.json
```

### Real sockets: Mac development check, not comparable to Linux results

Three `strata serve` processes on 127.0.0.1 (ports 7101-7103 and 7111-7113) on an Apple M2, with fsync on every append and three clients running puts and gets throughout. Each round SIGKILLs the leader process, measures the recovery time, then restarts the killed process. Recovery time is measured from the SIGKILL of the leader to the first successful committed client write on the new leader.

| kills | linearizability | lost acknowledged writes | terms with two leaders | ops completed / indeterminate | recovery min / median / p90 / max (ms) | JSON |
|------:|-----------------|-------------------------:|-----------------------:|------------------------------:|---------------------------------------:|------|
| 20 | ok | 0 | 0 | 5,391 / 149 | 182.4 / 236.5 / 282.7 / 384.5 | [results/m4/real-cluster-mac.json](results/m4/real-cluster-mac.json) |

```sh
cargo run -p strata-server --release --example real_cluster -- --kills 20 --out results/m4/real-cluster-mac.json
```

The recovery goal was a median under 1,000 ms; this run's median is 236.5 ms. With the 150-300 ms election timeout, most of the recovery time is the wait for followers to notice the leader is gone.

## M5: topics, consumer groups, group commit, compaction

### Simulator (virtual time)

Each run is fully determined by its seed and profile. The `topics` profile adds producers, consumer group members and compaction to `faults` ([ADR 0007](docs/adr/0007-topics-groups-group-commit-compaction.md)). These runs are on the tree after every M5 fix.

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | snapshots / InstallSnapshot sent | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------:|---------------------------------------:|------|
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,974 | 31,835 | 0 | 103,418 / 770,645 | 4,661,224 / 73,756 / 1,400,011 | [results/m5/faults-0-9999.json](results/m5/faults-0-9999.json) |
| membership | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,736 | 31,650 | 36,423 | 122,714 / 642,832 | 4,524,565 / 86,876 / 1,467,706 | [results/m5/membership-0-9999.json](results/m5/membership-0-9999.json) |
| topics | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,037 | 31,678 | 0 | 157,084 / 1,368,544 | 4,673,708 / 72,181 / 1,392,974 | [results/m5/topics-0-9999.json](results/m5/topics-0-9999.json) |

In the `topics` run, 2,013,797 records were acknowledged, 1,152,513 were fetched, 200,927 offset commits were accepted and 142,284 rejected (stale generation or not the owner), compaction ran 911,581 times, and groups moved through 324,897 generations.

```sh
cargo run -p strata-sim --release --example run_seeds -- --profile faults --from 0 --count 10000 --millis 10000 --out results/m5/faults-0-9999.json
cargo run -p strata-sim --release --example run_seeds -- --profile membership --from 0 --count 10000 --millis 10000 --out results/m5/membership-0-9999.json
cargo run -p strata-sim --release --example run_seeds -- --profile topics --from 0 --count 10000 --millis 10000 --out results/m5/topics-0-9999.json
```

The first measured run of all three profiles, on commit b7b6e3b, found a real bug: `membership` seed 8622 ended with no leader (1 violation in 10,000; `faults` and `topics` had 0). It is fixed ([seed 8622](seeds/m5/8622.md)), and the table above is the re-run after the fix. The first run's JSON is kept in [results/m5/pre-fix/](results/m5/pre-fix/); it was moved there after the run, so its recorded `--out` path names `results/m5/`.

### Injected bugs (injected, never counted as found)

| injected bug | profile | seeds | runs that caught it | JSON |
|--------------|---------|-------|--------------------:|------|
| `injected-read-without-quorum` | faults | 0-499 | 77 (15.4%), all as linearizability violations | [results/m5/injected-read-faults-0-499.json](results/m5/injected-read-faults-0-499.json) |
| `injected-commit-stale-generation` | topics | 0-499 | 22 (4.4%), all as `offset-regression`, first at seed 16 | [results/m5/injected-generation-topics-0-499.json](results/m5/injected-generation-topics-0-499.json) |

```sh
cargo run -p strata-sim --release --features strata-raft/injected-read-without-quorum --example run_seeds -- --profile faults --from 0 --count 500 --millis 10000 --out results/m5/injected-read-faults-0-499.json
cargo run -p strata-sim --release --features strata-broker/injected-commit-stale-generation --example run_seeds -- --profile topics --from 0 --count 500 --millis 10000 --out results/m5/injected-generation-topics-0-499.json
```

The read rate rose because two in three partitions now isolate the current leader and clients issue seven gets in eight while a partition is active. The target was at least 10%.

### Group commit: Mac development check, not comparable to Linux results

Three `strata serve` processes on 127.0.0.1 (ports 7101-7103 and 7111-7113) on an Apple M2, fsync on every sync (`STRATA_FSYNC=always`, `F_FULLFSYNC`), one topic with 3 partitions, 32 concurrent producers each sending one 1 KiB record per produce, a 5-second warm-up and a 30-second measured window. Latency is from client send to the acknowledged produce.

| group commit | writes in 30 s | writes/s | p50 (ms) | p99 (ms) | max (ms) | JSON |
|--------------|---------------:|---------:|---------:|---------:|---------:|------|
| on | 36,143 | 1,204.8 | 25.18 | 84.43 | 152.75 | [results/m5/produce-gc-on-mac.json](results/m5/produce-gc-on-mac.json) |
| off | 4,412 | 147.1 | 216.53 | 274.96 | 440.43 | [results/m5/produce-gc-off-mac.json](results/m5/produce-gc-off-mac.json) |

```sh
cargo run -p strata-server --release --example produce_bench -- --group-commit on --out results/m5/produce-gc-on-mac.json
cargo run -p strata-server --release --example produce_bench -- --group-commit off --out results/m5/produce-gc-off-mac.json
```

The target was at least 5x the writes/s of group commit off; this run gives 8.2x (1,204.8 / 147.1). Each setting was run once. With it off, the leader syncs and replicates one proposal per step, so 32 producers queue behind one fsync at a time.

## M6: Kubernetes operator, kind e2e, Chaos Mesh, metrics and tracing

### M5 carry-over re-runs

Re-run of the M4 real-socket leader-kill check and the M3 `fsync-lies` profile on the merged M5 tree (commit `c07055d`).

#### Real sockets on M5 code: Mac development check, not comparable to Linux results

| kills | linearizability | lost acknowledged writes | terms with two leaders | final states converged | ops completed / indeterminate | recovery min / median / p90 / max (ms) | JSON |
|------:|-----------------|-------------------------:|-----------------------:|------------------------|------------------------------:|---------------------------------------:|------|
| 20 | ok | 0 | 0 | true | 5,496 / 161 | 175.3 / 215.7 / 511.8 / 769.8 | [results/m6/real-cluster-mac.json](results/m6/real-cluster-mac.json) |

```sh
cargo run -p strata-server --release --example real_cluster -- --kills 20 --out results/m6/real-cluster-mac.json
```

#### `fsync-lies` on M5 code (virtual time)

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | dropped / duplicated messages | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|------------------------------:|---------------------------------------:|------|
| fsync-lies | 0-999 | 10000 | 1,000 | 21 (expected under a lying disk) | 979 / 0 / 0 | 3,471 | 3,151 | 441,959 / 43,967 | 464,315 / 7,455 / 139,832 | [results/m6/fsync-lies-0-999.json](results/m6/fsync-lies-0-999.json) |

```sh
cargo run -p strata-sim --release --example run_seeds -- --profile fsync-lies --from 0 --count 1000 --millis 10000 --out results/m6/fsync-lies-0-999.json
```

Compared to M3's 14 violations (6 `recovery`, 6 `liveness`, 2 `state-machine-safety`), M5's 21 violations (2.1%) are 13 `liveness` (7 voters applied 0 entries, 6 lagged behind the leader), 5 `state-machine-safety`, 3 `committed-entry-stability` (new kind vs M3: 2 runs where a node lost committed entries in seeds 234 and 764, and 1 run where a node changed the committed entry at index 51 in seed 201), and 0 `recovery`. `recovery` dropped to 0 because M5's torn-tail recovery truncates a partial frame followed by zeros instead of failing open as corrupt, letting more lying-disk schedules reach `liveness`, `state-machine-safety` or `committed-entry-stability` (where a lost vote or lost synced entries let another leader commit a conflicting term at an already-committed index or truncate below `commit`). All 21 are expected under a lying disk and are not counted as bugs.

### Rolling upgrade on kind: Mac development check on kind

Three-node `StrataCluster` on kind v0.33.0 (Kubernetes v1.37.0) on an Apple M2. Three concurrent clients write and read continuously through the client Service with a 5-second retry budget while `spec.image` changes from `strata:v1` to `strata:v2` (followers upgraded first, leader last).

| ops completed / indeterminate | failed writes (>5 s) | lost acknowledged writes | linearizability | terms with two leaders | leader elections | recovery min / median / max (ms) | JSON |
|------------------------------:|---------------------:|-------------------------:|-----------------|-----------------------:|-----------------:|---------------------------------:|------|
| 976 / 0 | 0 | 0 | ok | 0 | 1 | 7.0 / 26.6 / 322.2 | [results/m6/rolling-upgrade-kind-mac.json](results/m6/rolling-upgrade-kind-mac.json) |

```sh
scripts/e2e.sh upgrade --out results/m6/rolling-upgrade-kind-mac.json
```

### Chaos Mesh scenarios on kind: Mac development check on kind

Three-node `StrataCluster` on kind v0.33.0 (Kubernetes v1.37.0) on an Apple M2 with Chaos Mesh v2.8.9 (using Chaos Mesh's official `toda` v0.5.0 `arm64` binary layered onto `chaos-daemon:v2.8.9`; see [ADR 0008](docs/adr/0008-operator-observability.md)). Each scenario runs 5 minutes (300 s) under 3 concurrent clients writing and reading through the client Service with a 5-second retry budget.

| scenario | ops completed | failed writes (>5 s) | lost acknowledged writes | linearizability | leader elections | recovery min / median / max (ms) | JSON |
|----------|--------------:|---------------------:|-------------------------:|-----------------|-----------------:|---------------------------------:|------|
| `leader-kill` | 26,256 | 0 | 0 | ok | 10 | 53.3 / 76.5 / 167.5 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `pod-kill` | 26,833 | 0 | 0 | ok | 1 | 5.1 / 12.1 / 61.9 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `pod-partition` | 26,864 | 0 | 0 | ok | 7 | 11.1 / 18.0 / 30.0 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `network-delay` | 4,237 | 0 | 0 | ok | 1 | 73.4 / 201.3 / 330.7 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `io-latency` | 26,323 | 0 | 0 | ok | 0 | 2.5 / 20.8 / 40.8 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |

```sh
scripts/chaos.sh all --out results/m6/chaos-kind-mac.json
```

The first measured chaos run, on commit `3a3e2cb`, found a real bug in `strata-server`'s `TcpNetwork`: under `network-delay` (100 ms egress delay, 200 ms RTT), only 452 ops completed with 109 failed writes and recovery stalls of 57,851.2–299,033.0 ms because an unbounded per-peer channel drained RPCs serially slower than the 50 ms heartbeat rate and used a 200 ms connect timeout ([details](seeds/m6/chaos-network-delay-serial-peer-send.md); pre-fix JSON kept in [results/m6/pre-fix/chaos-kind-mac.json](results/m6/pre-fix/chaos-kind-mac.json)). After commit `ae43b1a`, `network-delay` completed 4,237 ops with 0 failed writes and 201.3 ms median recovery.

## M7: Linux benchmarks vs etcd and Redpanda, TLA+ spec, million-seed run

### Linux cloud benchmarks (AWS `i4i.xlarge`, `us-east-2`)

Four `i4i.xlarge` instances (3 servers + 1 client; Intel Xeon 8375C, 4 vCPU, 32 GiB RAM, 1×937 GB local NVMe SSD formatted `ext4` with `noatime`, Ubuntu 24.04, kernel `7.0.0-1021-aws`) in one AWS `us-east-2` cluster placement group. All three systems ran as plain Linux processes, one at a time, driven by the same harness (`crates/strata-bench`), with 10 s warm-up and 60 s measured. Full fairness settings and versions are in [benchmark-fairness.md](docs/design/benchmark-fairness.md) and [ADR 0009](docs/adr/0009-benchmarks-and-tla.md):

- **Strata**: `STRATA_FSYNC=always`, `STRATA_GROUP_COMMIT=on`, `STRATA_METRICS_ADDR=off`, tracing off; linearizable reads via read-index quorum heartbeats.
- **etcd `v3.7.4`**: default fsync-per-commit, default linearizable reads (`serializable=false`).
- **Redpanda `v26.3.1`**: `write_caching_default=false` (verified via `rpk cluster config get`), `acks=all` (`-1`), replication factor 3, 3 partitions, compression off.

#### KV workloads (`kv-write`, `kv-read`, 256 B values)

| workload | clients | system | ops in 60 s | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | errors | JSON |
|----------|--------:|--------|------------:|------:|---------:|---------:|----------:|-------:|------|
| `kv-write` | 1 | Strata | 76,489 | 1,274.8 | 0.76 | 0.97 | 7.62 | 0 | [results/m7/strata-kv-write-c1.json](results/m7/strata-kv-write-c1.json) |
| `kv-write` | 1 | etcd `v3.7.4` | 108,122 | 1,802.0 | 0.57 | 0.75 | 1.40 | 0 | [results/m7/etcd-kv-write-c1.json](results/m7/etcd-kv-write-c1.json) |
| `kv-write` | 16 | Strata | 635,391 | 10,589.9 | 1.30 | 7.97 | 10.16 | 0 | [results/m7/strata-kv-write-c16.json](results/m7/strata-kv-write-c16.json) |
| `kv-write` | 16 | etcd `v3.7.4` | 863,147 | 14,385.8 | 1.08 | 2.66 | 4.18 | 0 | [results/m7/etcd-kv-write-c16.json](results/m7/etcd-kv-write-c16.json) |
| `kv-write` | 64 | Strata | 1,244,783 | 20,746.4 | 2.26 | 12.43 | 15.85 | 0 | [results/m7/strata-kv-write-c64.json](results/m7/strata-kv-write-c64.json) |
| `kv-write` | 64 | etcd `v3.7.4` | 1,897,587 | 31,626.5 | 1.96 | 4.80 | 6.58 | 0 | [results/m7/etcd-kv-write-c64.json](results/m7/etcd-kv-write-c64.json) |
| `kv-read` | 16 | Strata | 861,339 | 14,355.6 | 1.11 | 1.57 | 1.79 | 0 | [results/m7/strata-kv-read-c16.json](results/m7/strata-kv-read-c16.json) |
| `kv-read` | 16 | etcd `v3.7.4` | 1,174,013 | 19,566.9 | 0.80 | 1.35 | 1.82 | 0 | [results/m7/etcd-kv-read-c16.json](results/m7/etcd-kv-read-c16.json) |
| `kv-read` | 64 | Strata | 1,208,957 | 20,149.3 | 3.17 | 4.11 | 4.53 | 0 | [results/m7/strata-kv-read-c64.json](results/m7/strata-kv-read-c64.json) |
| `kv-read` | 64 | etcd `v3.7.4` | 3,395,808 | 56,596.8 | 1.09 | 2.37 | 3.37 | 0 | [results/m7/etcd-kv-read-c64.json](results/m7/etcd-kv-read-c64.json) |

#### Log workloads (`log-produce`, `log-consume`, 1 KiB records, 3 partitions)

| workload | clients / rate | system | records in 60 s | rec/s | p50 (ms) | p99 (ms) | p999 (ms) | errors (`errors_by_kind`) | JSON |
|----------|---------------:|--------|----------------:|------:|---------:|---------:|----------:|---------------------------|------|
| `log-produce` | 1 | Strata | 69,049 | 1,150.8 | 0.74 | 0.92 | 15.92 | 854 (`strata:NotLeader`: 854) | [results/m7/pre-m8/strata-log-produce-c1.json](results/m7/pre-m8/strata-log-produce-c1.json) |
| `log-produce` | 1 | Redpanda `v26.3.1` | 145,387 | 2,423.1 | 0.28 | 2.67 | 3.33 | 0 | [results/m7/pre-m8/redpanda-log-produce-c1.json](results/m7/pre-m8/redpanda-log-produce-c1.json) |
| `log-produce` | 16 | Strata | 3,584 | 59.7 | 268.29 | 280.32 | 283.39 | 0 | [results/m7/pre-m8/strata-log-produce-c16.json](results/m7/pre-m8/strata-log-produce-c16.json) |
| `log-produce` | 16 | Redpanda `v26.3.1` | 1,106,081 | 18,434.7 | 0.84 | 1.26 | 3.38 | 0 | [results/m7/pre-m8/redpanda-log-produce-c16.json](results/m7/pre-m8/redpanda-log-produce-c16.json) |
| `log-produce` | 64 | Strata | 27,648 | 460.8 | 149.38 | 203.39 | 208.51 | 0 | [results/m7/pre-m8/strata-log-produce-c64.json](results/m7/pre-m8/strata-log-produce-c64.json) |
| `log-produce` | 64 | Redpanda `v26.3.1` | 3,007,781 | 50,129.7 | 1.22 | 3.18 | 3.99 | 0 | [results/m7/pre-m8/redpanda-log-produce-c64.json](results/m7/pre-m8/redpanda-log-produce-c64.json) |
| `log-consume` | 1,000/s | Strata | 22,898 | 381.6 | 165.50 | 374.53 | 381.69 | 0 prod / 0 cons | [results/m7/pre-m8/strata-log-consume.json](results/m7/pre-m8/strata-log-consume.json) |
| `log-consume` | 1,000/s | Redpanda `v26.3.1` | 48,655 | 810.9 | 1.50 | 131.46 | 358.65 | 3,424 prod (`produce:kafka:connect_error`: 3,424) / 0 cons | [results/m7/pre-m8/redpanda-log-consume.json](results/m7/pre-m8/redpanda-log-consume.json) |

#### Leader-kill recovery (`recovery`, 20 SIGKILLs under 16-client `kv-write` load, 256 B values)

| system | kills | background ops / errors (`errors_by_kind`) | min (ms) | median (ms) | p90 (ms) | max (ms) | JSON |
|--------|------:|--------------------------------------------|---------:|------------:|---------:|---------:|------|
| Strata | 20 | 458,537 / 4,717 (`grpc:Unavailable`: 2,481, `strata:NotLeader`: 2,236) | 182.9 | 230.6 | 288.3 | 321.7 | [results/m7/strata-recovery.json](results/m7/strata-recovery.json) |
| etcd `v3.7.4` | 20 | 139,168 / 52 (`grpc:Unknown`: 31, `timeout`: 21) | 1,056.4 | 1,466.1 | 1,680.2 | 1,881.6 | [results/m7/etcd-recovery.json](results/m7/etcd-recovery.json) |

Commands:

```sh
scripts/m7-cost.sh
STRATA_M7_MAX_USD=5 scripts/m7-cloud.sh
```

Every workload ran on commit `1506fb7` against a freshly wiped `/data/<system>` directory; each JSON file's `command` field records the exact `strata-bench` invocation. Findings (losses stated plainly):

- **KV (Strata vs etcd)**: After fixing missing `TCP_NODELAY` on accepted sockets (`d34dfba`), Strata's 16-client `kv-read` rose from 382.1 to 14,355.6 ops/s (p50 42.02 ms → 1.11 ms, p99 42.21 ms → 1.57 ms), and `kv-write` p99 dropped from ~42 ms to 7.97 ms (c=16) and 12.43 ms (c=64), with 0 errors across all KV runs. Strata still loses to etcd at every concurrency level: 1,274.8 vs 1,802.0 (c=1), 10,589.9 vs 14,385.8 (c=16), and 20,746.4 vs 31,626.5 writes/s (c=64); 14,355.6 vs 19,566.9 (c=16) and 20,149.3 vs 56,596.8 linearizable reads/s (c=64).
- **Log (Strata vs Redpanda)**: Strata loses to Redpanda on every log workload. Redpanda delivers 2,423.1 / 18,434.7 / 50,129.7 rec/s at 1 / 16 / 64 producers with 0 errors and 1.26–3.18 ms p99, vs Strata's 1,150.8 / 59.7 / 460.8 rec/s. In Strata's `log-produce` c=1 run, all 854 errors were `strata:NotLeader` during transient leader changes under snapshot load (0 rejected or lost writes). In Strata's `log-produce` c=16 (59.7 rec/s, p50 268.29 ms, 0 errors), c=64 (460.8 rec/s, p50 149.38 ms, 0 errors), and `log-consume` (381.6 rec/s, p50 165.50 ms, 0 errors), a lagging follower crossed a 1,000-entry snapshot boundary after partition logs grew past Strata's documented 4 MiB unchunked `InstallSnapshot` limit, causing the leader to synchronously re-read partition logs via `Machine::ship` on the single `NodeLoop` thread while Redpanda spreads 3 Raft groups across 3 Seastar brokers. On Redpanda `log-consume` (810.9 rec/s, p50 1.50 ms, p99 131.46 ms), all 3,424 produce errors were `produce:kafka:connect_error` (0 consume errors) because `run_log_consume` clones `KafkaDriver` per spawned send, opening a fresh TCP socket per request at 1,000/s.
- **Recovery (Strata vs etcd)**: With the concurrent 200 ms per-endpoint probe (`0234921`), Strata's median recovery is 230.6 ms (182.9–321.7 ms; default election timeout 150–300 ms) and etcd's median recovery is 1,466.1 ms (1,056.4–1,881.6 ms; default election timeout 1,000 ms). Background errors during the 20 kills were `grpc:Unavailable` (2,481) and `strata:NotLeader` (2,236) on Strata, and `grpc:Unknown` (31) and `timeout` (21) on etcd.

#### Before the fix

After the 42 ms floor was removed, Strata log-produce with 16 clients fell from [2,315.5 rec/s](results/m7/pre-fix/strata-log-produce-c16.json) to [59.7 rec/s](results/m7/pre-m8/strata-log-produce-c16.json).

The initial M7 Linux run hit a ~42 ms latency floor on Strata (`kv-read` c=16 p50 42.02 ms, ~42 ms p99/p999 across KV and log-produce) because `TcpIncoming::from(listener)` in `strata-server` left `TCP_NODELAY` unset on accepted client and peer sockets, colliding with Linux's 40 ms delayed ACK timer ([details](seeds/m7/nodelay-missing-on-accepted-sockets.md), fixed in `d34dfba`; local Mac development check before/after in [results/m7/nodelay-check-mac.json](results/m7/nodelay-check-mac.json)); etcd's 7,024.8 ms recovery median reflected the old sequential recovery probe hitting etcd's 7 s forwarding timeout rather than etcd recovery.

| workload | clients / rate | system | ops / rec in 60 s | rate (/s) | p50 / med (ms) | p99 / p90 (ms) | p999 / max (ms) | errors | JSON |
|----------|---------------:|--------|------------------:|----------:|---------------:|---------------:|----------------:|-------:|------|
| `kv-write` (256 B) | 1 | Strata | 76,823 | 1,280.4 | 0.72 | 0.93 | 10.84 | 0 | [pre-fix/strata-kv-write-c1.json](results/m7/pre-fix/strata-kv-write-c1.json) |
| `kv-write` (256 B) | 1 | etcd `v3.7.4` | 106,848 | 1,780.8 | 0.57 | 0.82 | 1.49 | 0 | [pre-fix/etcd-kv-write-c1.json](results/m7/pre-fix/etcd-kv-write-c1.json) |
| `kv-write` (256 B) | 16 | Strata | 230,312 | 3,838.5 | 1.29 | 41.95 | 42.37 | 0 | [pre-fix/strata-kv-write-c16.json](results/m7/pre-fix/strata-kv-write-c16.json) |
| `kv-write` (256 B) | 16 | etcd `v3.7.4` | 903,612 | 15,060.2 | 1.05 | 2.41 | 3.81 | 0 | [pre-fix/etcd-kv-write-c16.json](results/m7/pre-fix/etcd-kv-write-c16.json) |
| `kv-write` (256 B) | 64 | Strata | 784,612 | 13,076.9 | 2.19 | 42.66 | 48.00 | 0 | [pre-fix/strata-kv-write-c64.json](results/m7/pre-fix/strata-kv-write-c64.json) |
| `kv-write` (256 B) | 64 | etcd `v3.7.4` | 1,926,757 | 32,112.6 | 1.95 | 4.54 | 6.12 | 0 | [pre-fix/etcd-kv-write-c64.json](results/m7/pre-fix/etcd-kv-write-c64.json) |
| `kv-read` (256 B) | 16 | Strata | 22,928 | 382.1 | 42.02 | 42.21 | 42.27 | 0 | [pre-fix/strata-kv-read-c16.json](results/m7/pre-fix/strata-kv-read-c16.json) |
| `kv-read` (256 B) | 16 | etcd `v3.7.4` | 1,245,102 | 20,751.7 | 0.76 | 1.19 | 1.88 | 0 | [pre-fix/etcd-kv-read-c16.json](results/m7/pre-fix/etcd-kv-read-c16.json) |
| `kv-read` (256 B) | 64 | Strata | 1,073,184 | 17,886.4 | 2.85 | 41.47 | 43.90 | 0 | [pre-fix/strata-kv-read-c64.json](results/m7/pre-fix/strata-kv-read-c64.json) |
| `kv-read` (256 B) | 64 | etcd `v3.7.4` | 3,539,137 | 58,985.6 | 1.07 | 1.83 | 3.16 | 0 | [pre-fix/etcd-kv-read-c64.json](results/m7/pre-fix/etcd-kv-read-c64.json) |
| `log-produce` (1 KiB, 3p) | 1 | Strata | 58,351 | 972.5 | 0.76 | 2.45 | 41.15 | 668 | [pre-fix/strata-log-produce-c1.json](results/m7/pre-fix/strata-log-produce-c1.json) |
| `log-produce` (1 KiB, 3p) | 1 | Redpanda `v26.3.1` | 182,847 | 3,047.4 | 0.27 | 0.53 | 3.12 | 0 | [pre-fix/redpanda-log-produce-c1.json](results/m7/pre-fix/redpanda-log-produce-c1.json) |
| `log-produce` (1 KiB, 3p) | 16 | Strata | 138,931 | 2,315.5 | 1.41 | 42.24 | 483.58 | 5,740 | [pre-fix/strata-log-produce-c16.json](results/m7/pre-fix/strata-log-produce-c16.json) |
| `log-produce` (1 KiB, 3p) | 16 | Redpanda `v26.3.1` | 1,155,061 | 19,251.0 | 0.81 | 1.20 | 3.06 | 0 | [pre-fix/redpanda-log-produce-c16.json](results/m7/pre-fix/redpanda-log-produce-c16.json) |
| `log-produce` (1 KiB, 3p, unwiped) | 64 | Strata | 0 | 0.0 | — | — | — | 767 | [pre-rerun/strata-log-produce-c64.json](results/m7/pre-rerun/strata-log-produce-c64.json) |
| `log-produce` (1 KiB, 3p, wiped) | 64 | Strata | 22,016 | 366.9 | 178.56 | 224.38 | 232.45 | 0 | [pre-fix/strata-log-produce-c64.json](results/m7/pre-fix/strata-log-produce-c64.json) |
| `log-produce` (1 KiB, 3p) | 64 | Redpanda `v26.3.1` | 3,048,271 | 50,804.5 | 1.22 | 3.07 | 3.73 | 0 | [pre-fix/redpanda-log-produce-c64.json](results/m7/pre-fix/redpanda-log-produce-c64.json) |
| `log-consume` (1 KiB, 3p) | 1,000/s | Strata | 53,675 | 894.6 | 2.64 | 418.30 | 745.47 | 6,324 / 1,259 | [pre-fix/strata-log-consume.json](results/m7/pre-fix/strata-log-consume.json) |
| `log-consume` (1 KiB, 3p) | 1,000/s | Redpanda `v26.3.1` | 58,517 | 975.3 | 0.75 | 81.28 | 133.50 | 1,483 / 0 | [pre-fix/redpanda-log-consume.json](results/m7/pre-fix/redpanda-log-consume.json) |
| `recovery` (20 kills) | 16 | Strata | 162,762 bg | — | 250.6 | 319.7 | 356.7 | 4,725 | [pre-fix/strata-recovery.json](results/m7/pre-fix/strata-recovery.json) |
| `recovery` (20 kills) | 16 | etcd `v3.7.4` | 901,485 bg | — | 7,024.8 | 7,026.8 | 7,027.4 | 0 | [pre-fix/etcd-recovery.json](results/m7/pre-fix/etcd-recovery.json) |

### TLA+ model checking (`spec/StrataRaft.tla`)

Exhaustive BFS with `tla2tools.jar v1.8.0` on `spec/StrataRaft.cfg` (3 servers, `Values = {v1}`, `MaxTerm = 3`, `MaxLogLen = 3`, one joint-consensus membership change, `SYMMETRY Permutations(Servers)`):

| states generated | distinct states | max depth | duration | invariants checked | errors |
|-----------------:|----------------:|----------:|---------:|-------------------|-------:|
| 10,132,723 | 1,510,105 | 19 | 3m 31s | `ElectionSafety`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, `ReadLinearizability` | 0 |

```sh
scripts/tlc.sh
```

### Million-seed simulator run (virtual time)

1,000,000 seeds not used by earlier milestones (`100000` upward, 10,000 virtual ms per run) run in parallel on the Mac; virtual time makes every run deterministic and machine-independent.

| profile | seeds | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | ops completed / indeterminate / failed | JSON |
|---------|-------|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------------:|------|
| `faults` | 100000-499999 | 400,000 | 0 | 400,000 / 0 / 0 | 1,400,259 | 1,275,058 | 0 | 186,255,514 / 2,941,585 / 55,687,091 | [100k](results/m7/seeds-faults-100000-199999.json), [200k](results/m7/seeds-faults-200000-299999.json), [300k](results/m7/seeds-faults-300000-399999.json), [400k](results/m7/seeds-faults-400000-499999.json) |
| `membership` | 100000-399999 | 300,000 | 0 | 300,000 / 0 / 0 | 1,043,186 | 955,812 | 1,088,746 | 135,117,712 / 2,636,826 / 44,328,796 | [100k](results/m7/seeds-membership-100000-199999.json), [200k](results/m7/seeds-membership-200000-299999.json), [300k](results/m7/seeds-membership-300000-399999.json) |
| `topics` | 100000-399999 | 300,000 | 0 | 299,990 / 0 / 10 | 1,055,489 | 955,459 | 0 | 140,084,983 / 2,165,082 / 42,120,269 | [100k](results/m7/seeds-topics-100000-149999.json), [150k](results/m7/seeds-topics-150000-199999.json), [200k](results/m7/seeds-topics-200000-249999.json), [250k](results/m7/seeds-topics-250000-299999.json), [300k](results/m7/seeds-topics-300000-349999.json), [350k](results/m7/seeds-topics-350000-399999.json) |
| **total** | — | **1,000,000** | **0** | **999,990 / 0 / 10** | **3,498,934** | **3,186,329** | **1,088,746** | **461,458,209 / 7,743,493 / 142,136,156** | 13 files in `results/m7/` |

In the 300,000 `topics` runs, 60,327,821 records were produced, 34,513,067 fetched, 6,021,456 offset commits accepted, 4,262,160 rejected, compaction ran 27,367,783 times, and groups moved through 9,704,597 generations. The 10 `topics` checker `unknown` seeds (`102359`, `137936`, `148947`, `162912`, `184686`, `226623`, `234516`, `257024`, `267417`, `350371`) each had 17–23 indeterminate rejected `CommitOffset` entries on one partition offset key that exhausted `strata-check`'s default 10,000,000-step DFS budget; all 10 were investigated and confirmed linearizable (0 bugs found).

```sh
cargo run -p strata-sim --release --example run_seeds -- --profile faults --from 100000 --count 100000 --millis 10000 --out results/m7/seeds-faults-100000-199999.json
```

### Simulated power-loss durability (`N = 10,000`, virtual time)

Dedicated run with `torn_writes=true` and `fsync_lies=false`: each seed exercises single-node power cuts plus a simultaneous full-cluster power loss and verifies every acknowledged write survives recovery.

| seeds | runs | power losses (full-cluster) | acknowledged writes | acknowledged writes lost | recovery errors | violations | JSON |
|-------|-----:|----------------------------:|--------------------:|-------------------------:|----------------:|-----------:|------|
| 0-9999 | 10,000 | 67,735 (10,000) | 1,721,340 | 0 | 0 | 0 | [results/m7/power-loss-0-9999.json](results/m7/power-loss-0-9999.json) |

```sh
cargo run -p strata-sim --release --example power_loss -- --from 0 --count 10000 --out results/m7/power-loss-0-9999.json
```
