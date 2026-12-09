# ADR 0006: Snapshots, membership change, read-index reads and transport

Status: accepted. Extends ADR 0004 (new inputs and outputs) and ADR 0005 (reads and client retries).

## Snapshots and compaction

- The application hands Raft `Input::Snapshot { index, data }` once it has applied `snapshot_every` entries since the last snapshot (default 1000; the simulator draws 20-69 per seed; tests use 50).
- Raft writes `snapshot-<index:020>` as `crc32c(payload): u32 LE | payload`, where the payload is a `SnapshotFile` (last included index, term, membership config, data). It syncs the new file, then removes older snapshot files. On open the newest valid file wins and every other snapshot file is removed, so a crash during a snapshot write leaves the previous snapshot in force.
- Compaction calls `Log::truncate_before(index)`, which removes only whole segments below the index. Records at or below the snapshot that survive in a partial segment are ignored.
- On open, if the log does not continue from the snapshot (no record at the snapshot index with the snapshot term), the log is reset to start at the snapshot index. Raft emits `Output::Restore` first whenever a snapshot exists.
- A leader whose follower needs a compacted entry sends one `InstallSnapshot` message (no chunking). The follower keeps its log suffix if it holds the snapshot's last entry with the same term, otherwise it discards its log. It then emits `Output::Restore`.

## Joint-consensus membership

- `Input::ChangeMembership(voters)` on the leader appends C_old,new. Once that commits, the leader appends C_new. A second request while a change is pending returns `Output::ChangeRefused`; a follower answers `NotLeader`.
- Config entries take effect when appended and are reverted if truncated. While joint, elections and commit need a majority of both C_old and C_new. A leader that is not in C_new keeps replicating without counting itself and steps down once C_new commits.
- A node only starts elections while it is a voter in the latest config in its log, committed or not (thesis section 4.1). M4 used the latest committed config instead; since a restart resets the commit index to the snapshot index, a node restarted from an older snapshot could miss that it was a voter, and a cluster whose only up-to-date voters had restarted that way never elected a leader (seed 8622, `seeds/m5/8622.md`, fixed in M5). A joining node starts with no config and receives entries or a snapshot from the leader.
- Config members carry their peer address, so the transport learns new nodes from the log.
- Deviations from the thesis:
  - **Leader stickiness (thesis section 4.2.3):** a node ignores a higher-term RequestVote while it has heard from a leader within the minimum election timeout. This stops removed servers from disrupting the cluster.
  - **Bootstrap config:** the first leader of a fresh cluster writes its bootstrap config as an explicit entry at index 1, so joining nodes see the config for every index (seed 17131, `seeds/m4/17131.md`).
  - **No catch-up phase:** there are no learners, so a new server counts toward C_new as soon as the joint config is in effect.

## Read-index reads

`Input::Read(id)` on the leader waits until the leader has committed an entry in its current term, records the commit index as the read index, and starts a heartbeat round. `AppendEntries` and `InstallSnapshot` carry the round number, and responses echo it. Once a majority of the current config (both halves while joint) has acknowledged that round, Raft emits `Output::ReadReady { id, index }`. The application answers once it has applied up to the index. Pending reads are dropped when a node becomes leader again, so acknowledgements from a new term never confirm an old read. Followers answer `NotLeader`. Gets no longer go through the log.

## Transport and node loop

- `strata-server` runs Raft unchanged. A peer gRPC service (`Peer.Send`) carries encoded `RaftMessage` bytes. `TcpNetwork` implements the `Network` trait: `send` queues into a bounded per-peer channel (32 messages; overflow is dropped and Raft retries) drained with pipelined HTTP/2 sends (up to 16 in flight, 1000 ms connect and request timeouts; fixed in M6 after 100 ms network delay stalled a serial unbounded queue, `seeds/m6/chaos-network-delay-serial-peer-send.md`), and `recv` drains an inbound channel fed by the peer service.
- The node loop is an OS thread that owns Raft, the KV and `FsDisk`. It ticks every 10 ms from `SystemClock` and takes peer messages and client requests from channels; tonic handlers only pass messages to it.
- The `Cluster` service on the client port has `Put`, `Get`, `ChangeMembership` and `Status`. A non-leader answers `ok: false` with a leader hint. A put accepted by a node that then loses leadership gets an error, because its outcome is unknown.
- Stopping a node ends the node loop and then shuts both servers down gracefully, which closes peer connections so a restarted node on the same ports is reachable (`seeds/m4/real-socket-restart-same-ports.md`).
- Manual clusters and the multi-process example use the ADR 0001 ports (client 7101-7103, peer 7111-7113). Tests bind `127.0.0.1:0`, so tests running in parallel, or beside a manual cluster, never collide.

## Simulator and client changes

- History timestamps are global event sequence numbers, so an operation that returned before another was called is never treated as concurrent with it.
- A client retries the same (client id, op id) up to a seeded 0-3 times after a timeout or a not-leader answer, and tries another node after a timeout. An operation no node ever accepted is recorded as failed and left out of the history; only possibly-accepted operations are indeterminate.
- The `membership` profile adds two spare node slots (up to five) and seeded add, remove and replace changes within 3-5 voters, including removing the leader. Extra invariants: committed configs agree by index, no snapshot covers an uncommitted index, and every node's KV equals a full replay at its applied index.
