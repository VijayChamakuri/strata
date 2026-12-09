# Bugs the simulator found

The simulator, fuzz targets, real sockets, chaos tests and benchmarks exposed the following defects. Each reproducer records the failure and its regression test.

| Milestone | Found by | Reproducer | Fix | What went wrong |
|---|---|---|---|---|
| M1 | Simulated disk test | [Zero-filled tail](../seeds/m1/zero-filled-tail.md) | [`c4486bb`](https://github.com/VijayChamakuri/strata/commit/c4486bb) | Recovery could interpret a zero-filled tail as an empty record because the checksum covered only the payload. |
| M4 | Simulator, membership profile | [Seed 17131](../seeds/m4/17131.md) | [`f1d1086`](https://github.com/VijayChamakuri/strata/commit/f1d1086) | A joining node could snapshot an empty membership because the bootstrap configuration never entered the Raft log. |
| M4 | Real-socket test | [Restart on the same ports](../seeds/m4/real-socket-restart-same-ports.md) | [`c07dd3d`](https://github.com/VijayChamakuri/strata/commit/c07dd3d) | `ClusterNode::stop` left peer connections open. Peers kept sending to the stopped node loop after a replacement started. |
| M5 | Simulator, faults profile | [Seed 87](../seeds/m5/87.md) | [`a2ed49d`](https://github.com/VijayChamakuri/strata/commit/a2ed49d) | A crash tore a group-commit batch. Recovery treated the partial frame followed by zeros as mid-log corruption and refused to open the log. |
| M5 | Simulator, topics profile | [Seed 2](../seeds/m5/2.md) | [`d11f8f4`](https://github.com/VijayChamakuri/strata/commit/d11f8f4) | A reopened partition assumed all bytes on disk were synced. It skipped the sync that should have made those records durable before the checkpoint. |
| M5 | Simulator, membership profile | [Seed 8622](../seeds/m5/8622.md) | [`75af40e`](https://github.com/VijayChamakuri/strata/commit/75af40e) | Voters with the newest log entries could restart from an older snapshot that excluded them. They would never campaign, so the cluster could stay without a leader. |
| M5 | `cargo-fuzz`, `raft_step` | [AppendEntries at index zero](../seeds/m5/fuzz-raft-step-prev-zero.md) | [`0cd26c2`](https://github.com/VijayChamakuri/strata/commit/0cd26c2) | A malformed append made the follower subtract from zero while calculating a rejection hint. |
| M5 | `cargo-fuzz`, `log_frames` | [Largest record offset](../seeds/m5/fuzz-log-frames-max-offset.md) | [`8e1d23f`](https://github.com/VijayChamakuri/strata/commit/8e1d23f) | A valid checksum let recovery accept the largest representable offset. Computing the next offset overflowed. |
| M6 | Chaos Mesh network-delay test | [Serial peer RPCs](../seeds/m6/chaos-network-delay-serial-peer-send.md) | [`ae43b1a`](https://github.com/VijayChamakuri/strata/commit/ae43b1a) | A serial, unbounded peer queue accumulated stale messages under network delay. Heartbeats fell behind and new writes stalled. |
| M7 | Linux benchmark | [Missing TCP_NODELAY](../seeds/m7/nodelay-missing-on-accepted-sockets.md) | [`d34dfba`](https://github.com/VijayChamakuri/strata/commit/d34dfba) | Accepted gRPC sockets left Nagle's algorithm enabled. Linux delayed ACKs imposed a latency floor. |
| M8 | M7 Linux benchmark and Colima reproduction | [Snapshot shipping on the node loop](../seeds/m8/snapshot-shipping-on-node-loop.md) | [`1f6bcce`](https://github.com/VijayChamakuri/strata/commit/1f6bcce) | Reading the partitions to prepare a snapshot blocked heartbeats and proposals. Large snapshots exceeded the peer's gRPC receive limit, so a follower could stay behind. |
| M8 | Colima follower-restart benchmark | [Snapshot chasing](../seeds/m8/snapshot-chasing.md) | [`7def23f`](https://github.com/VijayChamakuri/strata/commit/7def23f), [`3ce5d20`](https://github.com/VijayChamakuri/strata/commit/3ce5d20), [`8ad0c7c`](https://github.com/VijayChamakuri/strata/commit/8ad0c7c) | Sustained writes moved the log checkpoint past the follower while it was installing a snapshot. The leader repeatedly sent a newer snapshot before the follower could catch up from the log. |
| M8 | Colima follower-restart benchmark | [Redundant snapshot transfer](../seeds/m8/redundant-snapshot-transfer.md) | [`fa1980e`](https://github.com/VijayChamakuri/strata/commit/fa1980e) | A delayed probe could start a second snapshot transfer even after the leader had resumed sending ordinary log entries. |

## Injected bugs

These deliberate faults validate the checks and are excluded from the findings.

| Injected feature | Evidence |
|---|---|
| `injected-commit-without-majority` | [Simulator regression test](../crates/strata-sim/tests/injected.rs) |
| `injected-read-without-quorum` | [Fault-profile results](../results/m5/injected-read-faults-0-499.json) |
| `injected-commit-stale-generation` | [Topics-profile results](../results/m5/injected-generation-topics-0-499.json) |
