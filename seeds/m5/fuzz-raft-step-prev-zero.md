# Fuzz finding (raft_step): AppendEntries at index 0 with a non-zero term underflowed

- Found by: the `raft_step` cargo-fuzz target in its first 60-second run on `nightly-2026-11-20`. Not a simulator seed.
- Input (21 bytes, hex): `27ff491a10f9efef24000841101000202020101010`. It decodes to an `AppendEntries` with `prev_log_index` 0 and a non-zero `prev_log_term`.
- Property violated: no panic on any decodable peer message. `handle_append` computed the rejection hint as `prev - 1`, which overflows when `prev_log_index` is 0. A debug build panics with `attempt to subtract with overflow`; a release build wraps silently.
- Scope: a correct leader never sends this message, because index 0 always has term 0. It needs a malformed or corrupted peer message, so one bad message on the peer port could stop a node.
- Fix: commit 0cd26c2. The hint uses `prev.saturating_sub(1)`, so the follower refuses the append and answers with hint 0.
- Regression test: `append_entries_at_index_zero_with_a_nonzero_term_is_refused` in `crates/strata-raft/src/tests.rs`. Before the fix it failed with `attempt to subtract with overflow`. After the fix, `raft_step` ran 5,064,091 inputs in 300 seconds without a crash.
