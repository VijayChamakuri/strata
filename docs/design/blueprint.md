# Strata blueprint

A Raft-replicated durable log and KV store in Rust, tested by a seed-replayable fault simulator and a linearizability checker.

## Features

- Raft from scratch: leader election, log replication, snapshots, joint-consensus membership change, read-index linearizable reads.
- Segmented append-only log with CRC, group commit, configurable fsync policy, compaction and crash recovery.
- Partitioned topics with consumer groups and committed offsets, plus a linearizable KV API over gRPC.
- Deterministic simulator: single-threaded virtual network, clock and disk behind traits; injects partitions, drops, duplication, reordering, torn writes and fsync lies; every failure replays from a seed.
- Linearizability checker (Porcupine-style) on recorded histories; bugs found become permanent regression seeds.
- Kubernetes operator (StatefulSet, rolling upgrade, safe scale), chaos tests, Prometheus metrics and tracing; optional TLA+ spec of the implemented variant.

## Components

| Id | Component | Responsibility |
|----|-----------|----------------|
| client | Clients | gRPC produce / consume / KV |
| api | Node API layer | tonic, auth, routing |
| raft | Raft module | leader, followers, snapshots |
| log | Log store | segments, CRC, index |
| sm | State machines | KV, partition logs |
| net | Transport trait | TCP or simulated |
| disk | Disk trait | real or faulty |
| sim | Simulator | virtual time, fault injection |
| chk | Linearizability checker | histories, seeds |
| op | K8s operator | StatefulSet, upgrades |
| obs | Prometheus + traces | latency, elections |

## Edges

| From | To | Label |
|------|----|-------|
| client | api | |
| api | raft | proposals |
| raft | log | append + fsync |
| raft | net | RPCs |
| log | disk | |
| raft | sm | apply |
| sim | net | replaces |
| sim | disk | faults |
| sim | chk | histories |
| op | api | manages nodes |
| api | obs | |

## Flow

1. Propose: a client write reaches the leader, which appends to its log and replicates to followers.
2. Persist: entries are batched and fsynced (group commit); a majority ack makes them committed.
3. Apply: committed entries apply to the KV or partition state machine; the client gets the response.
4. Fail: in simulation the harness drops, delays and reorders messages and corrupts disk writes on a schedule derived from one seed.
5. Check: recorded client histories go to the linearizability checker; any violation prints the seed that reproduces it.
6. Run for real: the same code runs over real TCP and disk in Kubernetes; the operator handles rollouts and replacement.

## Stack

- Rust: tokio, tonic, prost, serde, crc32c; traits for time, network, disk.
- Testing: custom simulator, proptest, cargo-fuzz, criterion, miri on unsafe code, optional TLA+.
- Platform: Docker, Kubernetes (kind in CI), kube-rs operator, Chaos Mesh, Terraform for a 3-node cloud cluster.
- Observability: Prometheus, Grafana, OpenTelemetry.

## Milestones

Ordered, one PR each.

- M0 Foundation.
- M1 Single-node durable log: segments, CRC, crash recovery, gRPC append and read, criterion benchmark. Done when the recovery test passes after kill -9.
- M2 3-node Raft (election + replication) inside the in-process deterministic simulator. Done when the cluster elects a leader and replicates under simulated delay and one seed gives a byte-identical trace.
- M3 Fault injection (partition, drop, duplicate, reorder, torn writes, fsync lies), KV state machine, linearizability checker, README with a replayed seed. Done when the simulator finds and reproduces a bug that is then fixed (injected bugs are labeled injected, never found).
- M4 Snapshots, joint-consensus membership change, read-index reads, real TCP + gRPC transport. Done when the same tests are green on real sockets.
- M5 Partitioned topics, consumer groups, offsets, group commit, compaction.
- M6 Kubernetes operator, kind e2e tests, Chaos Mesh scenarios, metrics.
- M7 Benchmarks vs etcd and a Kafka-compatible broker on identical hardware; optional TLA+.
- M8 Write-up "Bugs the simulator found", publish crate and image, open the break-it challenge.

## Targets

Results link to their measurements.

- Simulated schedules: 1 million with zero reported violations after fixes. [Per-profile JSON](../../BENCHMARKS.md#million-seed-simulator-run-virtual-time)
- Bug findings include seeds and other reproducers. [Bug write-up](../bugs-found.md)
- Recovery: new leader serving writes within 0.322 s in the measured Linux run. [Recovery JSON](../../results/m7/strata-recovery.json)
- Throughput: writes/s and p99 on 3 nodes of AWS `i4i.xlarge` against etcd for KV and Redpanda for the log. [Strata KV JSON](../../results/m7/strata-kv-write-c16.json) · [etcd KV JSON](../../results/m7/etcd-kv-write-c16.json) · [Strata log JSON](../../results/m7/strata-log-produce-c16.json) · [Redpanda log JSON](../../results/m7/redpanda-log-produce-c16.json)
- Durability: zero acknowledged writes lost across 10,000 power-loss simulations. [Power-loss JSON](../../results/m7/power-loss-0-9999.json)
- Operations: three-node rolling upgrade with zero failed writes and zero lost acknowledged writes within the measured retry budget. [Kind upgrade JSON](../../results/m8/upgrade-0178002-to-HEAD-mac.json)
