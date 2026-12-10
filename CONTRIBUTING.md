# Contributing to Strata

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
cargo test -p strata-raftlog-sim --features strata-raft/injected-commit-without-majority --test injected
cargo test -p strata-raftlog-sim --features strata-raft/injected-read-without-quorum --test injected_read
cargo test -p strata-raftlog-sim --features strata-broker/injected-commit-stale-generation --test injected_generation
cargo +nightly-2026-11-20 fuzz run log_frames -- -max_total_time=60
cargo +nightly-2026-11-20 fuzz run raft_step -- -max_total_time=60
cargo run -p strata-raftlog-server -- serve
cargo run -p strata-raftlog-server -- health 127.0.0.1:7101
cargo run -p strata-raftlog-server -- append 127.0.0.1:7101 hello
cargo run -p strata-raftlog-server -- read 127.0.0.1:7101 0 10
scripts/e2e.sh all
scripts/chaos.sh all
scripts/tlc.sh
scripts/m7-cost.sh
STRATA_M7_MAX_USD=8 scripts/m7-cloud.sh
docker compose up -d
```

Cluster mode: `strata serve` with `STRATA_PEERS` (`1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113`), optional `STRATA_PEER_ADDR`, `STRATA_METRICS_ADDR` (9201-9203), optional `OTEL_EXPORTER_OTLP_ENDPOINT` (off by default); clients use `strata kv put|get`, `strata members`, `strata topic create`, `strata produce` and `strata consume`; `STRATA_GROUP_COMMIT` (on or off) sets group commit, `STRATA_CATCH_UP_ENTRIES` (default 5000) the log entries always kept behind each snapshot and `STRATA_MAX_PINNED_ENTRIES` (default 1000000) the most kept for a follower installing one. Compose uses ADR 0001 ports (client 7101-7103, peer 7111-7113, metrics 9201-9203, Prometheus 9093, Grafana 3500; Tempo internal only). Tests bind `127.0.0.1:0`.

`STRATA_CLIENT_TOKEN` enables bearer authentication on the client gRPC listener. The CLI reads the same variable. Peer RPCs and metrics bind separately.

The toolchain is pinned in `rust-toolchain.toml`. `protoc` is vendored; no system install is needed. Fuzzing alone uses the pinned `nightly-2026-11-20` with cargo-fuzz 0.13.2 (`rustup toolchain install nightly-2026-11-20 --profile minimal`, `cargo install cargo-fuzz --version 0.13.2 --locked`); `fuzz/` is outside the workspace.

`.github/workflows/nightly.yml` runs 20,000 seeds per profile every night from a date-derived start seed and uploads failing seeds with replay commands. It never pushes: commit each failing seed as a regression test with its `seeds/mX/SEED.md`.

## Determinism rules (strata-core, strata-sim, strata-log, strata-raft, strata-kv, strata-broker, strata-check)

- No I/O, no tokio, no threads, no wall clock in these crates; all disk access goes through the `Disk` trait.
- All randomness comes from `SplitMix64` seeded from one u64. No OS entropy.
- Use `BTreeMap`/`BTreeSet` wherever iteration order matters; never iterate a `HashMap` to decide behaviour.
- Time only moves when the harness advances `SimClock`.
- The same seed must give an identical trace; keep a test that proves it.
- Property tests use a fixed `RngSeed` and no failure-persistence files.
- Every crate keeps `#![forbid(unsafe_code)]`.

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
- Cloud runs (`scripts/m7-cloud.sh`) require `STRATA_M7_MAX_USD`, price live via `scripts/m7-cost.sh`, and destroy all AWS resources on exit; never run `terraform apply` without explicit approval.
- Deliberate bugs live behind `injected-*` cargo features, are always labeled injected and are never counted as found. Each real found bug gets `seeds/mX/SEED.md`, its own `fix(...)` commit and a replay test.
- Pin third-party GitHub Actions by full commit SHA with a version comment.
- Use only the ports allocated in ADR 0001.
- The configured git user is the only author. No Co-authored-by trailers or attribution lines in commits or PRs.

## Current state

M7 merged: Linux benchmarks, TLA+, million-seed run; runs in results/m7/.
