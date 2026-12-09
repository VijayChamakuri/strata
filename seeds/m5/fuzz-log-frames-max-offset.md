# Fuzz finding (log_frames): a record at offset u64::MAX overflowed the next offset

- Found by: the `log_frames` cargo-fuzz target on `nightly-2026-11-20`, in the 60-second run on the final tree. Not a simulator seed.
- Input (127 bytes, hex): `2a00000003c4ec1fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff056a425b0000000a00000000000000434300056a425b0000000a353c00000000040000`. Its first frame has a valid CRC and offset `u64::MAX`; libFuzzer's comparison tracing found the CRC.
- Property violated: opening arbitrary segment bytes either fails cleanly or gives a usable log. `Log::open` computed the next offset as `last offset + 1`, which overflows. A debug build panics with `attempt to add with overflow`; a release build wraps the next offset to 0.
- Scope: the bug came with M5's offset-in-frame format. Strata never writes such an offset; it needs a corrupt or crafted segment file.
- Fix: commit 8e1d23f. `Log::open` refuses a record at offset `u64::MAX` as corrupt, like an offset out of order.
- Regression test: `a_record_at_the_largest_offset_is_refused_as_corrupt` in `crates/strata-log/tests/log.rs`. Before the fix it failed with `attempt to add with overflow`.
