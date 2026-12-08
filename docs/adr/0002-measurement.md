# ADR 0002: Measurement

Status: accepted

- Committed write: acknowledged only after a majority appended and synced it under the stated fsync policy.
- Determinism: one seed drives all randomness, ordering, delays and faults. No wall clock and no OS threads in the simulated path. The same seed gives an identical trace, and this is tested.
- Bugs found: only bugs the simulator found itself, each with a committed seed and test. Injected bugs are labeled and never counted.
- Recovery time: from killing the leader to the first committed write on the new leader, repeated; report median and spread.
- Throughput and latency: writes/s and p50/p99, stating value size, batching, fsync policy, client count, hardware and duration.
- Durability: zero acknowledged writes lost across N simulated power losses.
- Comparisons: identical hardware and equivalent durability settings; losses are published too.
- Platform: Mac numbers are development checks only.
