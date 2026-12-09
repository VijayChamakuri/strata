# M1 log recovery: a zero-filled tail looked like an empty record

- Reproduction: `cargo test -p strata-raftlog-log --test log zero_filled_tail_is_truncated`. The test appends zero bytes to the last segment of a log on `SimDisk`, then reopens it.
- Cause: an all-zero header gives an empty payload and a zero checksum. The original checksum covered only the payload, so recovery could accept the tail as another record.
- Fix: [`c4486bb`](https://github.com/VijayChamakuri/strata/commit/c4486bbf466eec128e17f5f0d13b653583e16557) adds the frame length to the checksum so recovery truncates the zero-filled tail.
