# ADR 0009: M7 Linux benchmarks and TLA+ specification

Status: accepted. Extends ADR 0002 (measurement), ADR 0004 (Raft core), ADR 0006 (snapshots, membership and read-index) and ADR 0007 (topics and group commit).

## Systems compared and why Redpanda

Strata implements both a linearizable KV store and a partitioned topic log over Raft, so M7 compares it against two production references on the same hardware:

- **etcd `v3.7.4`**: the standard Raft-backed linearizable KV store (`kv-write`, `kv-read`, leader-kill `recovery`).
- **Redpanda `v26.3.1`**: a Kafka-compatible broker built directly on Raft with native C++/Seastar I/O, no JVM or ZooKeeper layer, and an explicit per-cluster fsync toggle (`write_caching_default=false`). That lets `strata-bench` compare majority-fsynced topic produce and consume directly without conflating JVM GC or asynchronous page-cache flush defaults.

A single harness binary (`crates/strata-bench`, `publish = false`) drives Strata (gRPC KV and Broker), etcd (v3 gRPC KV and Maintenance), and Redpanda (pure-Rust Kafka wire protocol) so latency histograms (`HdrHistogram`) and load shapes are identical across systems.

## Fairness settings and instance choice

All three systems run one at a time as plain Linux processes (no Kubernetes or containers) on freshly wiped data directories across 3 server nodes and 1 client node in AWS `us-east-2` inside one cluster placement group:

- **Instance**: `i4i.xlarge` (4 vCPU Intel Xeon 8375C, 32 GiB RAM, one 937 GB local NVMe SSD formatted `ext4` with `noatime`, 20 GiB `gp3` root). Local NVMe avoids EBS network jitter and burst-credit variance.
- **Durability**: Strata runs `STRATA_FSYNC=always` and `STRATA_GROUP_COMMIT=on`; etcd runs its default fsync-per-commit and linearizable reads (`serializable=false`); Redpanda runs `write_caching_default=false` and `acks=all` (`-1`), replication factor 3, 3 partitions, uncompressed. No system is tuned outside [benchmark-fairness.md](../design/benchmark-fairness.md).

## Cloud cost guard

`deploy/aws/` provisions a single VPC, subnet, placement group, intra-VPC + operator-`/32` SSH security group (no public service ports, no stored secrets), and 4 `i4i.xlarge` instances tagged `project=strata-m7`.

- `scripts/m7-cost.sh` queries live AWS Pricing API rates (`aws pricing get-products`) and checks the `L-1216C47A` vCPU quota (16 vCPUs required) using profile `conductor`.
- `scripts/m7-cloud.sh` refuses to start without a positive `STRATA_M7_MAX_USD`, computes a hard watchdog timeout from the live hourly rate with 20% headroom for teardown, and installs an `EXIT`/`INT`/`TERM` trap that always runs `terraform destroy`.
- CI runs `terraform fmt -check` and `terraform validate` only, never `apply`.

## TLA+ specification (`spec/StrataRaft.tla`)

`spec/StrataRaft.tla` and `spec/StrataRaft.cfg` model the exact Raft variant implemented in `crates/strata-raft`, checked with `tla2tools.jar v1.8.0` (SHA256-verified in `scripts/tlc.sh` and run in CI).

**Covered:**
- Bootstrap config entry appended on the first election (`MakeConfigEntry(newTerm, Servers, {})`) and no-op entry on later elections.
- Joint consensus (`voters` + `oldVoters`), one membership change at a time (`~HasJointChange`, latest config committed), automatic finalization to `C_new`, and removed-leader step-down after `C_new` commits.
- Campaign rule from the latest config in a node's log, whether committed or uncommitted (matches the M5 seed 8622 fix).
- Leader stickiness (`leaderHeard`) suppressing higher-term vote disruption while a leader is active, plus split/failed elections and crash-restarts preserving `currentTerm`, `votedFor` and `log`.
- Read-index linearizable reads (`waiting` until a current-term entry commits, then `pending` until a heartbeat quorum confirms leadership).
- Five invariants: `ElectionSafety`, `LogMatching`, `LeaderCompleteness`, `StateMachineSafety`, and `ReadLinearizability`.

**Left out:**
- Snapshots, log compaction and `InstallSnapshot` (covered by the simulator's `faults`, `membership` and `topics` profiles).
- Disk corruption, torn writes and fsync lies (covered by `crates/strata-sim/src/power_loss.rs` and `fsync-lies`).
- Wall-clock election/heartbeat timers and real TCP framing (modeled nondeterministically via `ExpireLeaderStickiness`, `SplitElection` and `AppendEntries` RPC steps rather than an unbounded message bag).
- Multi-key KV and topic/consumer-group state machines (covered by the deterministic simulator and `strata-check`).
