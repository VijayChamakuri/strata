# Benchmark fairness (M7)

Every Linux comparison number in `BENCHMARKS.md` and `README.md` comes from running the same client harness (`crates/strata-bench`) against Strata, etcd and Redpanda on identical AWS hardware under equivalent durability settings.

## Hardware and topology

- Cloud and region: AWS `us-east-2` (US East, Ohio), single cluster placement group.
- Instances: 3 server nodes and 1 client node, all `i4i.xlarge` (4 vCPU Intel Xeon 8375C, 32 GiB RAM, one 937 GB local NVMe SSD, up to 10 Gbps networking).
- Storage: root volume 20 GiB `gp3` EBS; every system's data directory is on the local NVMe formatted `ext4` (`noatime`) mounted at `/data`.
- Deployment: plain Linux processes on Ubuntu 24.04 (no Kubernetes, no containers). Only one system runs at a time, and `/data/<system>` is wiped clean and the cluster restarted before every workload run for every system.
- Network: intra-VPC traffic only inside one security group; no public service ports.

## Pinned versions and durability settings

| System | Pinned version | Durability and fairness settings |
|--------|----------------|----------------------------------|
| Strata | `HEAD` (recorded as `git_sha` in each JSON) | `STRATA_FSYNC=always` (fsync before acknowledging every commit), `STRATA_GROUP_COMMIT=on`, `STRATA_METRICS_ADDR=off`, `OTEL_EXPORTER_OTLP_ENDPOINT` unset. Reads use read-index linearizable quorum heartbeats. |
| etcd | `v3.7.4` (`etcd-v3.7.4-linux-amd64.tar.gz`, SHA256 `a0d47d07d081c12611fe69dc81a16ae8dd758401c0fe3a83d508823a1dac558e`) | Default fsync-per-commit (`--unsafe-no-fsync` never set), default linearizable reads (`RangeRequest.serializable = false`), 3-node cluster. |
| Redpanda | `v26.3.1` (`redpanda=26.3.1-1`, `redpanda-rpk=26.3.1-1`, `redpanda-tuner=26.3.1-1` from `linux.pkg.redpanda.com`) | `write_caching_default: false` (fsyncs on a majority before acknowledging), `acks=all` (`acks=-1`), replication factor 3, 3 partitions, uncompressed records, `default_topic_replications: 3`. |

No competitor is tuned below its documented defaults and Strata is not tuned beyond the settings above.

## Workloads

All workloads run 10 seconds of warm-up followed by 60 seconds measured, once per system, with throughput and p50/p99/p999 latency taken from `strata-bench`'s own `HdrHistogram`.

- `kv-write` (Strata, etcd): puts of 256-byte values on random keys (10,000-key keyspace), at 1, 16 and 64 concurrent clients.
- `kv-read` (Strata, etcd): linearizable gets of 256-byte values (pre-populated 1,000-key keyspace), at 16 and 64 concurrent clients.
- `log-produce` (Strata, Redpanda): 1 KiB uncompressed records, majority acks, 3 partitions, at 1, 16 and 64 concurrent producers.
- `log-consume` (Strata, Redpanda): end-to-end produce-to-consume latency at a fixed produce rate (1,000 records/s, 1 KiB records, 3 partitions), measured with monotonic timestamps inside the single harness process (no cross-host clock skew).
- `recovery` (Strata, etcd): SIGKILL the current leader process 20 times under 16-client `kv-write` load (256-byte values); measure from kill invocation to the first committed write on the new leader (min, median, p90, max), restarting the killed node after each recovery.
- Every Strata log run also records each node's Raft term, leader flag and installed-snapshot count at the start and end of the run (`result.raft_nodes`), so leader changes during the run are visible in its JSON.

## Known architectural differences

- **Single Raft group vs per-partition Raft**: Strata replicates all 3 topic partitions through one Raft group (ADR 0007). Redpanda runs an independent Raft group per partition and distributes partition leaders across all 3 brokers.
- **Follower forwarding vs leader hints**: etcd followers forward client `Put` and linearizable `Range` calls to the leader. Strata followers return `leader_hint` and the client routes directly to the leader.
- **Consumer fetch polling**: Kafka `Fetch` v4 supports server-side long-polling (`max_wait_ms`); Strata `Fetch` executes an immediate read-index check and the harness sleeps 1 ms when empty.
