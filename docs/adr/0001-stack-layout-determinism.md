# ADR 0001: Stack, layout and determinism

Status: accepted

## Layout

A Rust Cargo workspace under `crates/`:

- `strata-proto`: gRPC definitions (tonic, prost; protoc vendored).
- `strata-core`: the `Clock`, `Disk` and `Network` seam traits and `SplitMix64`.
- `strata-sim`: deterministic implementations of the seams.
- `strata-server`: real `Clock` and `Disk`, the gRPC service and the `strata` binary.

Later crates arrive with the milestone that needs them: `strata-log` at M1, `strata-raft` at M2 (see ADR 0004), `strata-check` at M3, `strata-operator` at M6.

Published Cargo packages use the `strata-raftlog-` prefix. The Rust library target names and the `strata` executable follow the names above. The benchmark and operator are workspace packages.

## Determinism

Raft is a synchronous, event-driven state machine in `strata-raft` (ADR 0004): messages, timer ticks and disk completions go in, actions come out (`step(event) -> actions`). `strata-server` is a thin tokio shell that performs real I/O. The simulator drives the same core with a virtual clock, in-memory disk and in-memory network, all seeded from one u64.

## Ports

Local services bind to loopback. Kubernetes and cloud nodes bind their cluster ports to the private network. The public demonstration exposes only its read-only status page.

| Use | Ports |
|-----|-------|
| Client gRPC | 7101-7103 |
| Raft peer | 7111-7113 |
| Metrics | 9201-9203 |
| Prometheus | 9093 |
| Grafana | 3500 |
| Public HTTP status | 80 |

Compose project `strata`; kind cluster `strata-dev`.

## Deferred

The real `Network` implementation (TCP + gRPC transport) lands in M4. M0 ships the trait and the simulated implementation only.
