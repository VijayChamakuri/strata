# ADR 0003: Log format

Status: accepted

## Frame

Each record is `len: u32 LE | crc32c(len, offset, payload): u32 LE | offset: u64 LE | payload`. The CRC covers the length, the offset and the payload, so sixteen zero bytes are not a valid empty record. M5 added the offset to the frame so that a compacted partition keeps its offsets with gaps (ADR 0007). `append` gives the next offset; `append_at` takes any offset at or above it. The Raft log stays dense, and `Raft::open` refuses a log with a gap.

## Segments

Segment files are named by the offset of their first record, zero-padded to 20 digits, with a `.log` suffix (`00000000000000000000.log`). A new segment starts when appending to the active one would take it past `segment_bytes` (default 64 MiB). A record larger than `segment_bytes` gets a segment of its own.

## Index

The offset index lives in memory only. `Log::open` rebuilds it by scanning every segment in order and reading each frame's offset; offsets must increase and be at least their segment's base. There is no on-disk index file; that trade-off is revisited if open time becomes a problem.

## Recovery

- In the last segment, a short frame, or a CRC-failing frame followed only by zero bytes to the end of the file, is a torn write: the tail is truncated from that frame onwards, synced, and appends continue at the next offset. This covers a frame cut off at the end of the file, an all-zero remainder, and, since group commit leaves several unsynced frames, a partial frame followed by a zero-filled rest (seed 87).
- Any other bad frame, a bad frame in an earlier segment, an offset that does not increase or is `u64::MAX`, or a malformed segment name makes `open` fail. A missing middle segment can no longer be told apart from a compaction gap here; `Raft::open` still refuses it for the Raft log.
- `open` removes a leftover `<segment>.compact` file from an interrupted compaction.
- After a failed write or fsync the log refuses further appends until it is reopened, because the on-disk tail is unknown.
- `truncate_after(offset)` removes every record at or after `offset`: later segments are removed newest first (`FsDisk::remove` syncs the directory), then the containing segment is truncated and synced. A crash part-way leaves a longer valid prefix, never a gap.

## Durability

- `FsyncPolicy::Always` (default): every append is synced before it is acknowledged.
- `FsyncPolicy::Never`: `append` does not sync. Since M5, Raft and the partition logs open their logs this way and call `Log::sync` themselves when the node's policy is `always` (group commit, ADR 0007). `sync` syncs every segment written since its last sync. A reopened log treats every segment as unsynced, because an earlier handle may have left bytes in the page cache (seed 2).
- `FsDisk` keeps one open handle per file. The first sync of a newly created file also fsyncs its directory, because a new segment is not durable until its directory entry is. On macOS `File::sync_all` issues `F_FULLFSYNC`.
- `SimDisk` tracks a synced length per file; `crash()` truncates every file to it and removes files whose creation was never synced. Torn writes and fsync lies arrive in M3.

## Benchmarks

M1 uses an example harness (`crates/strata-log/examples/append_bench.rs`) instead of criterion. ADR 0002 requires p99 and raw samples; the harness times every append and writes the command, git SHA, dirty flag, hardware, OS, fsync policy, summary and raw samples to JSON under `results/`.

## Compaction

`compact(classify)` keeps, in closed segments only, the newest record for each key the caller's `classify` returns, unless the caller marks it removable (an expired tombstone). It writes each changed segment to `<segment>.compact`, syncs it, then renames it over the segment, so a crash leaves the old or the new segment. Offsets do not change. See ADR 0007.
