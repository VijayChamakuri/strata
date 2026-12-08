# Benchmarks

These are macOS development checks on an Apple M2 MacBook Air. They are not comparable to Linux results and do not belong in any README results table. Each row is copied by hand from the JSON file named in it, which also holds the git SHA, OS and raw per-append latency samples.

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
