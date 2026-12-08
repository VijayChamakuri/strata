# Benchmarks

These are macOS development checks on an Apple M2 MacBook Air. They are not comparable to Linux results and do not belong in any README results table. Each row is copied by hand from the JSON file named in it, which also holds the git SHA, OS and raw per-append latency samples.

## M1: single-node append (`Log<FsDisk>`)

| fsync | value size | records | appends/s | p50 (µs) | p99 (µs) | JSON |
|-------|-----------:|--------:|----------:|---------:|---------:|------|
| always | 1024 B | 2,000 | 333.8 | 3000.250 | 4789.209 | [results/m1/append-always-mac.json](results/m1/append-always-mac.json) |
| never | 1024 B | 100,000 | 382,318.8 | 1.833 | 6.125 | [results/m1/append-never-mac.json](results/m1/append-never-mac.json) |

Commands:

```sh
cargo run -p strata-log --release --example append_bench -- --records 2000 --value-bytes 1024 --fsync always --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-always-mac.json
cargo run -p strata-log --release --example append_bench -- --records 100000 --value-bytes 1024 --fsync never --hardware "Apple M2 MacBook Air (dev check)" --out results/m1/append-never-mac.json
```

One client, one appender thread, no batching. `fsync always` on macOS issues `F_FULLFSYNC` per append. `fsync never` is not durable and exists only to show the cost of the write path without syncs.
