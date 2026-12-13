# Benchmarks

Every number below is copied from the linked JSON file in `results/`, which records the command, git SHA, environment, settings, and raw measurements. AWS Linux benchmarks run on four `i4i.xlarge` instances in `us-east-2` and are labeled **AWS**. Simulator runs use virtual time and are machine-independent. Historical M1–M6 host runs on an Apple M2 MacBook Air are labeled **Mac dev-only** and are not comparable to AWS Linux results.

## Headline results

- **Leader-kill recovery (AWS):** Strata median **230.6 ms** ([`results/m7/strata-recovery.json`](results/m7/strata-recovery.json)) vs etcd `v3.7.4` median **1,466.1 ms** ([`results/m7/etcd-recovery.json`](results/m7/etcd-recovery.json)) over `n = 20` leader SIGKILLs under 16-client `kv-write` load (256 B values) on four AWS `i4i.xlarge` instances (`us-east-2`, 3 server nodes + 1 client, Intel Xeon 8375C, 1×937 GB local NVMe `ext4`, Linux `7.0.0-1021-aws`, fsync on commit). Both systems ran on their default timeouts ([`scripts/m7-cloud.sh`](scripts/m7-cloud.sh)): Strata used [`RaftConfig`](crates/strata-raft/src/lib.rs#L43-L57) defaults (heartbeat 50 ms, election timeout randomized 150-300 ms) and etcd `v3.7.4` used its [defaults](https://github.com/etcd-io/etcd/blob/v3.7.4/server/embed/config.go#L533-L534) (heartbeat 100 ms, election timeout 1,000 ms randomized up to 2,000 ms). Most of the gap comes from those timeout settings, so this compares each system's defaults, not election speed at equal settings.
- **Deterministic simulation (virtual time):** **1,000,000** simulated seeds (`400,000` `faults`, `300,000` `membership`, `300,000` `topics`; `10,000` virtual ms per run) with **0** linearizability violations (`999,990` checker ok, `0` violations, `10` budget-limited unknown on `topics`; 13 JSON files linked under [Million-seed simulator run](#million-seed-simulator-run-virtual-time)).
- **Simulated power-loss durability (virtual time):** **1,721,340** acknowledged writes with **0** lost and **0** recovery errors across `n = 10,000` runs (`67,735` power losses including `10,000` full-cluster cuts, `torn_writes=true`, `fsync_lies=false`; [`results/m7/power-loss-0-9999.json`](results/m7/power-loss-0-9999.json)).
- **Real bugs found:** **13** real bugs found and fixed across simulation, fuzzing, chaos tests, and Linux benchmarks ([`docs/bugs-found.md`](docs/bugs-found.md)).

## M7 and M8: AWS Linux benchmarks and large-scale verification

### AWS Linux benchmarks (AWS `i4i.xlarge`, `us-east-2`)

Four AWS `i4i.xlarge` instances (3 server nodes + 1 client; Intel Xeon Platinum 8375C, 1×937 GB local NVMe SSD formatted `ext4` with `noatime`, Linux kernel `7.0.0-1021-aws`) in AWS `us-east-2`. Systems ran as plain Linux processes, one at a time, driven by `crates/strata-bench`, with 10 s warm-up and 60 s measured. Full fairness settings and versions are in [benchmark-fairness.md](docs/design/benchmark-fairness.md) and [ADR 0009](docs/adr/0009-benchmarks-and-tla.md):

- **Strata**: `STRATA_FSYNC=always`, `STRATA_GROUP_COMMIT=on`, `STRATA_METRICS_ADDR=off`, tracing off, 3 server nodes; linearizable reads via read-index quorum heartbeats.
- **etcd `v3.7.4`**: default fsync-per-commit, default linearizable reads (`serializable=false`), 3 server nodes.

#### Leader-kill recovery (AWS, `n = 20` SIGKILLs under 16-client `kv-write` load, 256 B values)

Strata median recovery is **230.6 ms** ([`results/m7/strata-recovery.json`](results/m7/strata-recovery.json)) vs etcd `v3.7.4` median **1,466.1 ms** ([`results/m7/etcd-recovery.json`](results/m7/etcd-recovery.json)) over `n = 20` leader SIGKILLs under 16-client `kv-write` load (256 B values) on four AWS `i4i.xlarge` instances (`us-east-2`, 3 servers + 1 client, local NVMe `ext4`, fsync on commit). Both systems ran on their default timeouts ([`scripts/m7-cloud.sh`](scripts/m7-cloud.sh)): Strata used [`RaftConfig`](crates/strata-raft/src/lib.rs#L43-L57) defaults (heartbeat 50 ms, election timeout randomized 150-300 ms) and etcd `v3.7.4` used its [defaults](https://github.com/etcd-io/etcd/blob/v3.7.4/server/embed/config.go#L533-L534) (heartbeat 100 ms, election timeout 1,000 ms randomized up to 2,000 ms). Most of the gap comes from those timeout settings, so this compares each system's defaults, not election speed at equal settings.

| system | kills (`n`) | background ops / errors (`errors_by_kind`) | min (ms) | median (ms) | p90 (ms) | max (ms) | JSON |
|--------|------------:|--------------------------------------------|---------:|------------:|---------:|---------:|------|
| Strata | 20 | 458,537 / 4,717 (`grpc:Unavailable`: 2,481, `strata:NotLeader`: 2,236) | 182.9 | 230.6 | 288.3 | 321.7 | [results/m7/strata-recovery.json](results/m7/strata-recovery.json) |
| etcd `v3.7.4` | 20 | 139,168 / 52 (`grpc:Unknown`: 31, `timeout`: 21) | 1,056.4 | 1,466.1 | 1,680.2 | 1,881.6 | [results/m7/etcd-recovery.json](results/m7/etcd-recovery.json) |

#### KV workloads (AWS, `kv-write`, `kv-read`, 256 B values, 60 s measured)

| workload | clients | system | ops in 60 s | ops/s | p50 (ms) | p99 (ms) | p999 (ms) | errors | JSON |
|----------|--------:|--------|------------:|------:|---------:|---------:|----------:|-------:|------|
| `kv-write` | 1 | Strata | 76,489 | 1,274.8 | 0.76 | 0.97 | 7.62 | 0 | [results/m7/strata-kv-write-c1.json](results/m7/strata-kv-write-c1.json) |
| `kv-write` | 16 | Strata | 635,391 | 10,589.9 | 1.30 | 7.97 | 10.16 | 0 | [results/m7/strata-kv-write-c16.json](results/m7/strata-kv-write-c16.json) |
| `kv-write` | 64 | Strata | 1,244,783 | 20,746.4 | 2.26 | 12.43 | 15.85 | 0 | [results/m7/strata-kv-write-c64.json](results/m7/strata-kv-write-c64.json) |
| `kv-read` | 16 | Strata | 861,339 | 14,355.6 | 1.11 | 1.57 | 1.79 | 0 | [results/m7/strata-kv-read-c16.json](results/m7/strata-kv-read-c16.json) |
| `kv-read` | 64 | Strata | 1,208,957 | 20,149.3 | 3.17 | 4.11 | 4.53 | 0 | [results/m7/strata-kv-read-c64.json](results/m7/strata-kv-read-c64.json) |

#### Log workloads (AWS, `log-produce`, `log-consume`, 1 KiB records, 3 partitions, 60 s measured)

| workload | clients / rate | system | records in 60 s | rec/s | p50 (ms) | p99 (ms) | p999 (ms) | errors (`errors_by_kind`) | JSON |
|----------|---------------:|--------|----------------:|------:|---------:|---------:|----------:|---------------------------|------|
| `log-produce` | 1 | Strata | 77,867 | 1,297.8 | 0.75 | 1.07 | 2.60 | 0 | [results/m7/strata-log-produce-c1.json](results/m7/strata-log-produce-c1.json) |
| `log-produce` | 16 | Strata | 657,220 | 10,953.7 | 1.43 | 2.77 | 3.61 | 0 | [results/m7/strata-log-produce-c16.json](results/m7/strata-log-produce-c16.json) |
| `log-produce` | 64 | Strata | 1,532,129 | 25,535.5 | 2.39 | 4.33 | 11.05 | 0 | [results/m7/strata-log-produce-c64.json](results/m7/strata-log-produce-c64.json) |
| `log-consume` | 1,000/s (16c) | Strata | 60,000 | 1,000.0 | 2.53 | 4.26 | 11.59 | 0 prod / 0 cons | [results/m7/strata-log-consume.json](results/m7/strata-log-consume.json) |

Commands:

```sh
scripts/m7-cost.sh
STRATA_M7_MAX_USD=5 scripts/m7-cloud.sh
STRATA_M7_RESUME=1 STRATA_M7_MAX_USD=2.90 scripts/m7-cloud.sh
```

The KV and recovery rows ran on `1506fb7`. The log rows ran on `0fe5413`. Each workload used freshly wiped data directories; the result JSONs record the exact commands and revisions. Previous log rows are archived under [results/m7/pre-m8/](results/m7/pre-m8/). [Rerun cost and teardown evidence](results/m8/log-rerun-cost-and-destroy.json).

- **KV (`TCP_NODELAY` fix)**: Setting `TCP_NODELAY` on accepted sockets (`d34dfba`, [details](seeds/m7/nodelay-missing-on-accepted-sockets.md)) raised 16-client `kv-read` from [382.1 ops/s](results/m7/pre-fix/strata-kv-read-c16.json) (p50 `42.02 ms`, p99 `42.21 ms`) to [14,355.6 ops/s](results/m7/strata-kv-read-c16.json) (p50 `1.11 ms`, p99 `1.57 ms`), and reduced `kv-write` p99 from [41.95 ms](results/m7/pre-fix/strata-kv-write-c16.json) to [7.97 ms](results/m7/strata-kv-write-c16.json) at 16 clients and from [42.66 ms](results/m7/pre-fix/strata-kv-write-c64.json) to [12.43 ms](results/m7/strata-kv-write-c64.json) at 64 clients, with 0 errors across all KV runs. Pre-fix AWS runs are kept in [results/m7/pre-fix/](results/m7/pre-fix/).
- **Log**: Strata produced 1,297.8 / 10,953.7 / 25,535.5 rec/s at 1 / 16 / 64 clients and consumed 60,000 records at 1,000.0 rec/s with a 4.26 ms p99 and 0 errors. Strata's leader and Raft term held across each run (terms 3 / 4 / 4 / 5 for `c1` / `c16` / `c64` / `consume`, recorded in `result.raft_nodes`).

### Million-seed simulator run (virtual time)

1,000,000 seeds (`100000` upward, `10,000` virtual ms per run) run in virtual time; every schedule is deterministic and machine-independent.

| profile | seeds | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | ops completed / indeterminate / failed | JSON |
|---------|-------|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------------:|------|
| `faults` | 100000-499999 | 400,000 | 0 | 400,000 / 0 / 0 | 1,400,259 | 1,275,058 | 0 | 186,255,514 / 2,941,585 / 55,687,091 | [100k](results/m7/seeds-faults-100000-199999.json), [200k](results/m7/seeds-faults-200000-299999.json), [300k](results/m7/seeds-faults-300000-399999.json), [400k](results/m7/seeds-faults-400000-499999.json) |
| `membership` | 100000-399999 | 300,000 | 0 | 300,000 / 0 / 0 | 1,043,186 | 955,812 | 1,088,746 | 135,117,712 / 2,636,826 / 44,328,796 | [100k](results/m7/seeds-membership-100000-199999.json), [200k](results/m7/seeds-membership-200000-299999.json), [300k](results/m7/seeds-membership-300000-399999.json) |
| `topics` | 100000-399999 | 300,000 | 0 | 299,990 / 0 / 10 | 1,055,489 | 955,459 | 0 | 140,084,983 / 2,165,082 / 42,120,269 | [100k](results/m7/seeds-topics-100000-149999.json), [150k](results/m7/seeds-topics-150000-199999.json), [200k](results/m7/seeds-topics-200000-249999.json), [250k](results/m7/seeds-topics-250000-299999.json), [300k](results/m7/seeds-topics-300000-349999.json), [350k](results/m7/seeds-topics-350000-399999.json) |
| **total** | — | **1,000,000** | **0** | **999,990 / 0 / 10** | **3,498,934** | **3,186,329** | **1,088,746** | **461,458,209 / 7,743,493 / 142,136,156** | 13 files in `results/m7/` |

In the 300,000 `topics` runs, 60,327,821 records were produced, 34,513,067 fetched, 6,021,456 offset commits accepted, 4,262,160 rejected, compaction ran 27,367,783 times, and groups moved through 9,704,597 generations. The 10 `topics` checker `unknown` seeds recorded in `checker.unknown_seeds` (`102359`, `137936`, `148947`, `162912`, `184686`, `226623`, `234516`, `257024`, `267417`, `350371`) exhausted the checker's DFS step budget; 0 violations were reported.

```sh
cargo run -p strata-raftlog-sim --release --example run_seeds -- --profile faults --from 100000 --count 100000 --millis 10000 --out results/m7/seeds-faults-100000-199999.json
```

### Simulated power-loss durability (`n = 10,000`, virtual time)

Dedicated run with `torn_writes=true` and `fsync_lies=false`: each seed exercises single-node power cuts plus a simultaneous full-cluster power loss and verifies every acknowledged write survives recovery.

| seeds | runs | power losses (full-cluster) | acknowledged writes | acknowledged writes lost | recovery errors | violations | JSON |
|-------|-----:|----------------------------:|--------------------:|-------------------------:|----------------:|-----------:|------|
| 0-9999 | 10,000 | 67,735 (10,000) | 1,721,340 | 0 | 0 | 0 | [results/m7/power-loss-0-9999.json](results/m7/power-loss-0-9999.json) |

```sh
cargo run -p strata-raftlog-sim --release --example power_loss -- --from 0 --count 10000 --out results/m7/power-loss-0-9999.json
```

### TLA+ model checking (`spec/StrataRaft.tla`)

TLC checks `ElectionSafety`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, and `ReadLinearizability` against [spec/StrataRaft.tla](spec/StrataRaft.tla) with [spec/StrataRaft.cfg](spec/StrataRaft.cfg) (`Servers = {s1, s2, s3}`, `Values = {v1}`, `MaxTerm = 3`, `MaxLogLen = 3`, symmetry reduction). CI runs TLC `v1.7.4` via [`scripts/tlc.sh`](scripts/tlc.sh); the original check recorded in [ADR 0009](docs/adr/0009-benchmarks-and-tla.md) used `v1.8.0`.

```sh
scripts/tlc.sh
```

## M1–M6 milestone history (virtual time and Mac dev-only)

### M1: single-node append (`Log<FsDisk>`, Mac dev-only)

Apple M2 MacBook Air (**Mac dev-only**, not comparable to AWS Linux results). One client, one appender thread, no batching. `fsync always` on macOS issues `F_FULLFSYNC` per append; `fsync never` is not durable.

| fsync | value size | records | appends/s | p50 (µs) | p99 (µs) | JSON |
|-------|-----------:|--------:|----------:|---------:|---------:|------|
| always | 1024 B | 2,000 | 333.8 | 3000.250 | 4789.209 | [results/m1/append-always-mac.json](results/m1/append-always-mac.json) |
| never | 1024 B | 100,000 | 382,318.8 | 1.833 | 6.125 | [results/m1/append-never-mac.json](results/m1/append-never-mac.json) |

```sh
cargo run -p strata-raftlog-log --release --example append_bench -- --records 2000 --value-bytes 1024 --fsync always --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-always-mac.json
cargo run -p strata-raftlog-log --release --example append_bench -- --records 100000 --value-bytes 1024 --fsync never --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-never-mac.json
```

### M2: 3-node Raft in the deterministic simulator (virtual time)

Virtual-time results (deterministic and machine-independent; message delay only).

| seeds | virtual ms per run | proposals per run | runs | violations | first leader min / median / p99 / max (virtual ms) | JSON |
|-------|-------------------:|------------------:|-----:|-----------:|---------------------------------------------------:|------|
| 0-9999 | 5000 | 20 | 10,000 | 0 | 152 / 207 / 424 / 685 | [results/m2/seeds-0-9999.json](results/m2/seeds-0-9999.json) |

```sh
cargo run -p strata-raftlog-sim --release --example run_seeds -- --from 0 --count 10000 --millis 5000 --out results/m2/seeds-0-9999.json
```

### M3: fault profiles, KV clients, and linearizability checking (virtual time)

Virtual-time results. Profiles are described in [ADR 0005](docs/adr/0005-faults-and-checking.md).

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | dropped / duplicated messages | ops completed / indeterminate | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|------------------------------:|------------------------------:|------|
| delay | 0-9999 | 5000 | 10,000 | 0 | 10,000 / 0 / 0 | 0 | 0 | 0 / 0 | 2,803,571 / 75 | [results/m3/delay-0-9999.json](results/m3/delay-0-9999.json) |
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,097 | 31,768 | 4,188,634 / 426,625 | 4,577,822 / 133,455 | [results/m3/faults-0-9999.json](results/m3/faults-0-9999.json) |
| fsync-lies | 0-999 | 10000 | 1,000 | 14 (expected under a lying disk) | 986 / 0 / 0 | 3,523 | 3,161 | 422,058 / 44,787 | 458,633 / 13,141 | [results/m3/fsync-lies-0-999.json](results/m3/fsync-lies-0-999.json) |

- The `delay` profile records 0 violations and first leader at min 152, median 207, p99 424, max 685 virtual ms, with 75 indeterminate ops.
- The 14 `fsync-lies` violations in [results/m3/fsync-lies-0-999.json](results/m3/fsync-lies-0-999.json) are 6 `recovery`, 6 `liveness`, and 2 `state-machine-safety`. Raft assumes acknowledged syncs are durable, so these are expected under a lying disk and are not counted as bugs ([failure modes](docs/design/failure-modes.md)).

### M4: snapshots, membership change, read-index reads, and real transport

#### Simulator (virtual time)

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | snapshots / InstallSnapshot sent | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------:|---------------------------------------:|------|
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,141 | 31,910 | 0 | 122,347 / 1,328,829 | 4,669,738 / 75,127 / 1,811,080 | [results/m4/faults-0-9999.json](results/m4/faults-0-9999.json) |
| membership | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,790 | 31,691 | 35,067 | 159,444 / 1,082,252 | 4,818,742 / 73,295 / 1,723,443 | [results/m4/membership-0-9999.json](results/m4/membership-0-9999.json) |

#### Real sockets (Mac dev-only, not comparable to AWS Linux results)

Apple M2 (**Mac dev-only**), 3 clients, `fsync=always`, `n = 20` leader SIGKILLs. Recovery time is measured from SIGKILL of the leader process to the first successful committed client write on the new leader; heartbeat 50 ms, election timeout 150-300 ms ([`RaftConfig`](crates/strata-raft/src/lib.rs#L43-L57) defaults).

| kills (`n`) | linearizability | lost acknowledged writes | terms with two leaders | ops completed / indeterminate | recovery min / median / p90 / max (ms) | JSON |
|------------:|-----------------|-------------------------:|-----------------------:|------------------------------:|---------------------------------------:|------|
| 20 | ok | 0 | 0 | 5,391 / 149 | 182.4 / 236.5 / 282.7 / 384.5 | [results/m4/real-cluster-mac.json](results/m4/real-cluster-mac.json) |

```sh
cargo run -p strata-raftlog-server --release --example real_cluster -- --kills 20 --out results/m4/real-cluster-mac.json
```

### M5: topics, consumer groups, group commit, and compaction

#### Simulator (virtual time)

Profiles described in [ADR 0007](docs/adr/0007-topics-groups-group-commit-compaction.md).

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | membership changes | snapshots / InstallSnapshot sent | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|-------------------:|---------------------------------:|---------------------------------------:|------|
| faults | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,974 | 31,835 | 0 | 103,418 / 770,645 | 4,661,224 / 73,756 / 1,400,011 | [results/m5/faults-0-9999.json](results/m5/faults-0-9999.json) |
| membership | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 34,736 | 31,650 | 36,423 | 122,714 / 642,832 | 4,524,565 / 86,876 / 1,467,706 | [results/m5/membership-0-9999.json](results/m5/membership-0-9999.json) |
| topics | 0-9999 | 10000 | 10,000 | 0 | 10,000 / 0 / 0 | 35,037 | 31,678 | 0 | 157,084 / 1,368,544 | 4,673,708 / 72,181 / 1,392,974 | [results/m5/topics-0-9999.json](results/m5/topics-0-9999.json) |

In [results/m5/topics-0-9999.json](results/m5/topics-0-9999.json), 2,013,797 records were produced, 1,152,513 fetched, 200,927 offset commits accepted, 142,284 rejected, compaction ran 911,581 times, and groups moved through 324,897 generations. The pre-fix run ([results/m5/pre-fix/membership-0-9999.json](results/m5/pre-fix/membership-0-9999.json)) found 1 violation in 10,000 (`membership` [seed 8622](seeds/m5/8622.md)); the table above is the post-fix rerun.

#### Injected bugs (virtual time; injected, never counted as found)

| injected bug | profile | seeds | runs that caught it | JSON |
|--------------|---------|-------|--------------------:|------|
| `injected-read-without-quorum` | faults | 0-499 | 77 of 500 (all linearizability violations) | [results/m5/injected-read-faults-0-499.json](results/m5/injected-read-faults-0-499.json) |
| `injected-commit-stale-generation` | topics | 0-499 | 22 of 500 (all `offset-regression`, first at seed 16) | [results/m5/injected-generation-topics-0-499.json](results/m5/injected-generation-topics-0-499.json) |

#### Group commit (Mac dev-only, not comparable to AWS Linux results)

Apple M2 (**Mac dev-only**), 3 nodes, `fsync=always`, 3 partitions, 32 concurrent producers sending 1 KiB records (1 record per produce), 5 s warm-up and 30 s measured.

| group commit | writes in 30 s | writes/s | p50 (ms) | p99 (ms) | max (ms) | JSON |
|--------------|---------------:|---------:|---------:|---------:|---------:|------|
| on | 36,143 | 1,204.8 | 25.18 | 84.43 | 152.75 | [results/m5/produce-gc-on-mac.json](results/m5/produce-gc-on-mac.json) |
| off | 4,412 | 147.1 | 216.53 | 274.96 | 440.43 | [results/m5/produce-gc-off-mac.json](results/m5/produce-gc-off-mac.json) |

```sh
cargo run -p strata-raftlog-server --release --example produce_bench -- --group-commit on --out results/m5/produce-gc-on-mac.json
cargo run -p strata-raftlog-server --release --example produce_bench -- --group-commit off --out results/m5/produce-gc-off-mac.json
```

### M6: Kubernetes operator, kind e2e, and Chaos Mesh

#### Real sockets on M5 code (Mac dev-only, not comparable to AWS Linux results)

Apple M2 (**Mac dev-only**), 3 clients, `fsync=always`, `n = 20` leader SIGKILLs; heartbeat 50 ms, election timeout 150-300 ms ([`RaftConfig`](crates/strata-raft/src/lib.rs#L43-L57) defaults).

| kills (`n`) | linearizability | lost acknowledged writes | terms with two leaders | final states converged | ops completed / indeterminate | recovery min / median / p90 / max (ms) | JSON |
|------------:|-----------------|-------------------------:|-----------------------:|------------------------|------------------------------:|---------------------------------------:|------|
| 20 | ok | 0 | 0 | true | 5,496 / 161 | 175.3 / 215.7 / 511.8 / 769.8 | [results/m6/real-cluster-mac.json](results/m6/real-cluster-mac.json) |

#### `fsync-lies` on M5 code (virtual time)

| profile | seeds | virtual ms per run | runs | violations | checker ok / violation / unknown | crashes | partitions | dropped / duplicated messages | ops completed / indeterminate / failed | JSON |
|---------|-------|-------------------:|-----:|-----------:|----------------------------------|--------:|-----------:|------------------------------:|---------------------------------------:|------|
| fsync-lies | 0-999 | 10000 | 1,000 | 21 (expected under a lying disk) | 979 / 0 / 0 | 3,471 | 3,151 | 441,959 / 43,967 | 464,315 / 7,455 / 139,832 | [results/m6/fsync-lies-0-999.json](results/m6/fsync-lies-0-999.json) |

The 21 `fsync-lies` violations in [results/m6/fsync-lies-0-999.json](results/m6/fsync-lies-0-999.json) are 13 `liveness`, 5 `state-machine-safety`, and 3 `committed-entry-stability` (seeds 201, 234, and 764), all expected under a lying disk and not counted as bugs.

#### Rolling upgrade on kind (Mac dev-only on kind, not comparable to AWS Linux results)

Apple M2 (**Mac dev-only**), kind `v0.33.0`, Kubernetes `v1.37.0`.

| ops completed / indeterminate | failed writes | lost acknowledged writes | linearizability | terms with two leaders | leader elections | recovery min / median / max (ms) | JSON |
|------------------------------:|--------------:|-------------------------:|-----------------|-----------------------:|-----------------:|---------------------------------:|------|
| 976 / 0 | 0 | 0 | ok | 0 | 1 | 7.0 / 26.6 / 322.2 | [results/m6/rolling-upgrade-kind-mac.json](results/m6/rolling-upgrade-kind-mac.json) |

```sh
scripts/e2e.sh upgrade --out results/m6/rolling-upgrade-kind-mac.json
```

#### Chaos Mesh scenarios on kind (Mac dev-only on kind, not comparable to AWS Linux results)

Apple M2 (**Mac dev-only**), kind `v0.33.0`, Kubernetes `v1.37.0`, Chaos Mesh `v2.8.9` (`toda` `v0.5.0` `arm64`, see [ADR 0008](docs/adr/0008-operator-observability.md)), 300 s per scenario.

| scenario | ops completed | failed writes | lost acknowledged writes | linearizability | leader elections | recovery min / median / max (ms) | JSON |
|----------|--------------:|--------------:|-------------------------:|-----------------|-----------------:|---------------------------------:|------|
| `leader-kill` | 26,256 | 0 | 0 | ok | 10 | 53.3 / 76.5 / 167.5 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `pod-kill` | 26,833 | 0 | 0 | ok | 1 | 5.1 / 12.1 / 61.9 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `pod-partition` | 26,864 | 0 | 0 | ok | 7 | 11.1 / 18.0 / 30.0 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `network-delay` | 4,237 | 0 | 0 | ok | 1 | 73.4 / 201.3 / 330.7 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |
| `io-latency` | 26,323 | 0 | 0 | ok | 0 | 2.5 / 20.8 / 40.8 | [results/m6/chaos-kind-mac.json](results/m6/chaos-kind-mac.json) |

```sh
scripts/chaos.sh all --out results/m6/chaos-kind-mac.json
```

The pre-fix chaos run ([results/m6/pre-fix/chaos-kind-mac.json](results/m6/pre-fix/chaos-kind-mac.json)) exposed a serial peer-send bug under `network-delay` (452 ops completed, 109 failed writes, recovery `57,851.2`–`299,033.0 ms`; [details](seeds/m6/chaos-network-delay-serial-peer-send.md)), fixed in `ae43b1a`.
