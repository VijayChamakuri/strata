# ADR 0003: Log format

Status: accepted

## Frame

Each record is `len: u32 LE | crc32c(len bytes, payload): u32 LE | payload`. The CRC covers the length field and the payload, so eight zero bytes are not a valid empty record. Records get dense u64 offsets starting at 0.

## Segments

Segment files are named by the offset of their first record, zero-padded to 20 digits, with a `.log` suffix (`00000000000000000000.log`). A new segment starts when appending to the active one would take it past `segment_bytes` (default 64 MiB). A record larger than `segment_bytes` gets a segment of its own.

## Index

The offset index lives in memory only. `Log::open` rebuilds it by scanning every segment in order. There is no on-disk index file; that trade-off is revisited if open time becomes a problem.

## Recovery

- In the last segment, a short frame, a CRC-failing frame that ends exactly at the end of the file, or a remainder that is all zero bytes (left by a power loss) is a torn write: the tail is truncated from that frame onwards, synced, and appends continue at the next offset.
- Any other bad frame, a bad frame in an earlier segment, a malformed segment name or a gap between segment base offsets makes `open` fail. Data is never dropped silently.
- After a failed write or fsync the log refuses further appends until it is reopened, because the on-disk tail is unknown.
- `truncate_after(offset)` removes every record at or after `offset`: later segments are removed newest first (`FsDisk::remove` syncs the directory), then the containing segment is truncated and synced. A crash part-way leaves a longer valid prefix, never a gap.

## Durability

- `FsyncPolicy::Always` (default): every append is synced before it is acknowledged.
- `FsyncPolicy::Never`: no syncs; for tests and benchmarks only.
- Group commit arrives in M5.
- `FsDisk` keeps one open handle per file. The first sync of a newly created file also fsyncs its directory, because a new segment is not durable until its directory entry is. On macOS `File::sync_all` issues `F_FULLFSYNC`.
- `SimDisk` tracks a synced length per file; `crash()` truncates every file to it and removes files whose creation was never synced. Torn writes and fsync lies arrive in M3.

## Benchmarks

M1 uses an example harness (`crates/strata-log/examples/append_bench.rs`) instead of criterion. ADR 0002 requires p99 and raw samples; the harness times every append and writes the command, git SHA, dirty flag, hardware, OS, fsync policy, summary and raw samples to JSON under `results/`.
