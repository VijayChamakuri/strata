# ADR 0007: Topics, consumer groups, group commit and compaction

Status: accepted. Extends ADR 0003 (log format), ADR 0004 (Raft storage) and ADR 0005 (simulator).

## One Raft group

Topics, partitions, consumer groups and the KV share one Raft group and one log. Multi-Raft (one group per partition) is out of scope: it needs placement, per-group snapshots and cross-group routing, and one group is enough to test the semantics.

## State machine

- `strata-broker` holds `Machine`, the single dispatcher for `Command` (kv.proto). Its `oneof` now has `Put` (handled by the unchanged M4 `Kv`, dedup included) and the broker commands from broker.proto: `CreateTopic`, `Produce`, `JoinGroup`, `Heartbeat`, `LeaveGroup` and `CommitOffset`.
- Every command carries `now_ms`, the proposing leader's clock (`SystemTime` since the epoch on real nodes, the virtual clock in the simulator). Applying any command first expires group members whose last heartbeat plus session timeout is before `now_ms`. Apply never reads a clock, so it stays deterministic.
- A produce names a partition, or a key whose `crc32c` modulo the partition count picks one. All values in a produce share its key.
- `Fetch` and `FetchOffset` are reads: the node answers them after a read-index check, once it has applied up to the read index, so a fetch never shows an uncommitted record.

## Partition storage and idempotent apply

- Each partition is a `strata-log` under the node's disk at `topics/<topic>-<partition>/`, through `Disk::scoped`. Topic names use letters, digits, `-` and `_`.
- A record is a `TopicRecord` holding the Raft index and leader time of the produce, its key and its value. The frame holds the offset (ADR 0003).
- The machine keeps each partition's next offset as replicated state: produce assigns offsets from it, densely from 0. A record is written only if its offset is not on disk yet. Replaying the Raft log after a crash, including a produce whose batch was torn, therefore never writes a record twice and gives every record the same offset.
- Partition logs are not synced per record. The Raft log makes entries durable, and records are re-derived from it. Before a snapshot (which lets Raft drop the entries) and before a compaction, the machine syncs every partition. A reopened log treats every segment as unsynced, so that sync also covers bytes an earlier handle left in the page cache (seed 2, `seeds/m5/2.md`).

## Snapshots and lagging nodes

- A snapshot holds the KV snapshot, each topic's cleanup policy and next offsets, and every group's generation, members (topics, session timeout, last heartbeat) and committed offsets. It holds no records.
- At a checkpoint the server captures each partition segment’s open file and byte length. Compaction replaces files by rename. Later appends and compactions therefore leave the captured prefix readable. The partition next offsets in the Raft snapshot bound every transfer.
- The leader always retains `catch_up_entries` trailing entries behind each snapshot (default 5,000, set by `STRATA_CATCH_UP_ENTRIES`; the simulator draws up to four checkpoint intervals per seed). When it sends a follower a snapshot, it also keeps every entry from that snapshot's index until the follower's match index reaches the commit index, the follower has been silent for 10 election timeouts after acknowledging the snapshot, or the pin spans more than `max_pinned_entries` (default 1,000,000, set by `STRATA_MAX_PINNED_ENTRIES`); after a dropped pin the follower gets a newer snapshot. A follower that never acknowledges keeps its pin until the cap. A leader re-elected with the same id keeps its pins; a node drops them when it follows another leader. A follower whose preceding entry is still in the log continues from the log. When the preceding entry is unavailable, the leader probes the peer with the snapshot’s index and term. A matching follower can acknowledge that prefix through the ordinary Raft append path. When the follower needs the snapshot, a worker prepares the records from the captured segments and streams them in chunks. The leader drops a prepared transfer if Raft has meanwhile started sending that follower log entries, for example after it installed the previous snapshot. The node loop continues sending heartbeats during the transfer. Peers predating the streaming RPC use their original unary protocol and receive limit.
- The receiver checks the complete stream length before submitting the snapshot to Raft. Raft checks its term and index and persists the complete snapshot before restoring the state machine. Restoration replaces each partition with the included records, preserving compaction gaps. Reopening the persisted snapshot repeats an interrupted installation. Local metadata checkpoints and snapshots from older versions retain their original recovery rules.
- Every transfer carries all partition records below the snapshot’s next offsets. With the 5,000-entry window alone, a restarted follower under sustained writes needed 7 transfers in each of three local trials and caught up only after the load ended (`results/m8/log-path-check.json`, `after_catch_up_window`). With pins that last through the install and across re-election of the same leader, it caught up while writes continued in three local trials, 5.1–14.4 s after the restart, after one transfer, or two when a different node became leader during the transfer (`after_pin_fix`).

## Consumer groups

- A group has a generation. A join by a new member, a join that changes a member's topics, a leave, or an expiry raises it by one. A join by an existing member with the same topics only refreshes its heartbeat.
- Assignment is computed from state, so every node agrees on it: for each topic, the members subscribed to it are sorted by id, and Kafka's range rule gives each one a contiguous block of partitions, the first `partitions % members` getting one extra.
- `CommitOffset` is accepted only if its generation equals the group's and the member owns the partition in it. Join and heartbeat replies return the generation and the member's assignment.

## Group commit

Raft no longer syncs per record. It writes to its log without syncing and, when the fsync policy is `always`, syncs once at the end of every `step`, before any message or apply leaves the step. `Input::Propose` takes a batch. With `group_commit` on (`STRATA_GROUP_COMMIT=on`, the default), the node loop drains every queued request and proposes them as one batch: one sync, then one `AppendEntries` per peer. With it off, it proposes each request in its own step, which syncs and replicates one entry per proposal as in M4. A follower syncs once per `AppendEntries` in both modes. A client is acknowledged only when its entry is applied, which needs a majority that each synced it. With several unsynced frames between syncs, a torn tail can be a partial frame followed by zeros; recovery treats that as torn (seed 87, `seeds/m5/87.md`).

## Compaction

- Only topics created with `compact` are compacted, and only their closed segments; the active segment is never touched. A record survives if it is the newest record for its key across the whole partition. An empty value is a tombstone: as the newest record for its key it is kept until its produce time plus `tombstone_ms` (default one day) has passed, then removed.
- Offsets never change, so a compacted partition has gaps.
- Each rewritten segment is written to `<segment>.compact`, synced, then renamed over the old segment (`Disk::rename`, which syncs the directory). A crash leaves either the old or the new segment, never neither; `Log::open` removes a leftover `.compact` file.
- Real nodes compact right after each snapshot; the simulator compacts each node at random times.

## Simulator and checker

- `topics` profile: everything in `faults`, plus clients that produce, create topics and act as group members that join, heartbeat, fetch, commit, leave, forget their membership (a crashed consumer) and time out. Each node is compacted at seeded times. Partition segments are 256-1023 bytes and `tombstone_ms` is 100-499 ms.
- Committed offsets per (group, topic, partition) go into the same history as KV keys and are checked as registers. A rejected commit stays in the history as a write that may or may not have happened, because an earlier attempt of a retried commit can have been accepted.
- Invariants, checked whenever a node writes, compacts or restores a partition, and on every voter at the end: every record a node holds equals the committed record at that offset; a missing offset is allowed only in a compact topic, and only if a newer committed record has the same key or it is an expired tombstone; an acknowledged produce's returned offset holds its records; a fetch returns only committed records; a committed offset never moves backward within a generation.

## Injected bug

`injected-commit-stale-generation` on `strata-broker` accepts a commit from a stale generation without the ownership check. `crates/strata-sim/tests/injected_generation.rs` requires the `topics` profile to find it within 500 seeds; it is caught as `offset-regression`. Run JSON lists every compiled injected bug under `injected`.

## No unsafe code, so no miri

Every crate, the fuzz targets and the proto build script carry `#![forbid(unsafe_code)]`. The build script passes the vendored `protoc` to prost-build instead of setting `PROTOC`. Miri checks undefined behaviour in unsafe code, so it is not needed while this holds.

## Fuzzing

`fuzz/` is a cargo-fuzz crate outside the workspace. `log_frames` opens a segment made of arbitrary bytes, then appends and reopens; `raft_step` decodes length-prefixed arbitrary bytes into ticks, proposals, reads and `RaftMessage`s for `Raft::step`. libFuzzer needs nightly Rust, so fuzzing is pinned to `nightly-2026-11-20` with cargo-fuzz 0.13.2; the workspace itself stays on the stable toolchain in `rust-toolchain.toml`. CI runs each target for 60 seconds.

## Nightly seed job

`.github/workflows/nightly.yml` runs 20,000 seeds of `delay`, `faults`, `membership` and `topics` every night, starting from seed `days since 1970-01-01 x 20,000`, so each night covers new seeds. `fsync-lies` is left out because violations are expected there. A run with a violation or a checker unknown fails and uploads its JSON and the replay command for each failing seed. The workflow never pushes; a person commits each failing seed as a regression test.
