# ADR 0004: Raft core

Status: accepted

## Placement

Raft lives in `strata-raft`, not in `strata-core` as ADR 0001 first said: it owns a `Log<D>`, and `strata-log` already depends on `strata-core`. `strata-raft` depends on `strata-core`, `strata-log` and `strata-proto`, and has no tokio, threads or wall clock. `SplitMix64` moved into `strata-core` so Raft can draw election timeouts without depending on the simulator.

## Interface

`Raft::open(id, peers, disk, config)` then `step(now_ms, input) -> Vec<Output>`.

- Inputs: a timer tick, a `RaftMessage` from a peer, or a client proposal. M4 adds snapshots, membership changes and reads (ADR 0006).
- Outputs, in order: messages to send, committed entries to apply (each exactly once, by index), or not-leader with the known leader id. M4 adds `Restore`, `ReadReady` and `ChangeRefused` (ADR 0006).
- Messages are the prost types in `proto/strata/v1/raft.proto`; the simulator sends them as encoded bytes through the `Network` trait, and M4 sends the same messages over gRPC.

## Storage

- The Raft log is a `Log<D>`. Raft index = log offset + 1. Each record is `term: u64 LE | payload`. A new leader appends an empty no-op entry.
- Hard state (current term, voted_for) is a separate append-only file `raft-state` on the same disk, made of 20-byte frames `crc32c(payload): u32 LE | term: u64 LE | voted_for: u64 LE` (0 = none). On open the last valid frame wins and anything after it is truncated. It is never overwritten in place.
- Every change to hard state and every log append is synced inside `step`, before `step` returns any message that depends on it.
- A follower removes a conflicting suffix with `Log::truncate_after`, which removes later segments (each removal syncs the directory) and then truncates and syncs the containing segment.

## Timers

Heartbeat every 50 ms. Election timeout drawn uniformly from 150 to 300 ms on every reset, from a `SplitMix64` seeded with the config seed and the node id.

## Commit rule

The leader advances the commit index to the highest index replicated on a majority whose entry has the leader's current term (Raft paper, section 5.4.2). Followers take `min(leader_commit, index of last new entry)` and never move the commit index backwards.

## Simulator

`strata_sim::Simulation::new(seed, config)` builds three nodes, each with its own `SimDisk`, sharing one `SimClock` and one `SimNetwork` (delay 1 to 30 ms). One `SplitMix64` seeded from the run seed derives the network seed, the Raft seed and the proposal times. Each virtual millisecond it delivers due messages, injects due proposals to the current leader, ticks every node and executes outputs.

The trace is a byte buffer of events `time: u64 LE | node: u64 LE | kind: u8 | len: u32 LE | bytes` for every send, delivery, proposal, missing leader and apply. A test asserts that one seed gives a byte-identical trace.

After every millisecond in which anything happened, the harness checks election safety, log matching (by term per index), that committed entries never change or disappear on nodes that know them as committed, and that every applied sequence is a prefix of the longest one. Entry data is compared through the applied sequences. At the end it checks that a leader was elected and every proposal accepted by a leader was applied on all three nodes. Any failure names the seed.
