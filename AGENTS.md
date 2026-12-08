# AGENTS.md

Strata: a Raft-replicated durable log and KV store in Rust, tested by a seed-replayable fault simulator and a linearizability checker.

## Spec

- `docs/design/blueprint.md`: features, components, flow, milestones, targets.
- `docs/adr/`: decisions (layout, determinism, ports, measurement).

These are the source of truth. Change them in the same PR as any code that departs from them.

## Build and test

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p strata-server -- serve
cargo run -p strata-server -- health 127.0.0.1:7101
cargo run -p strata-server -- append 127.0.0.1:7101 hello
cargo run -p strata-server -- read 127.0.0.1:7101 0 10
```

The toolchain is pinned in `rust-toolchain.toml`. `protoc` is vendored; no system install is needed.

## Determinism rules (strata-core, strata-sim, strata-log)

- No I/O, no tokio, no threads, no wall clock in these crates; all disk access goes through the `Disk` trait.
- All randomness comes from `SplitMix64` seeded from one u64. No OS entropy.
- Use `BTreeMap`/`BTreeSet` wherever iteration order matters; never iterate a `HashMap` to decide behaviour.
- Time only moves when the harness advances `SimClock`.
- The same seed must give an identical trace; keep a test that proves it.

## Rules

- One PR per milestone, on branch `mX-short-name`.
- Write the simplest code that passes the tests.
- No comments or docstrings; one short line only for a non-obvious invariant.
- No dead code. No empty placeholder crates.
- Every feature lands with its test.
- Locally, run lint, format and tests for the code touched.
- Never merge, tag or release.
- No secrets. `.env` is gitignored; `.env.example` holds only variables the code reads, with empty secret values.
- Never invent a number. Published numbers come only from JSON in `results/`.
- Pin third-party GitHub Actions by full commit SHA with a version comment.
- Use only the ports allocated in ADR 0001.
- The configured git user is the only author. No Co-authored-by trailers or attribution lines in commits or PRs.

## Current state

M1 merged: single-node durable log, crash recovery, gRPC append/read. Mac dev-check benchmarks in results/m1/.
