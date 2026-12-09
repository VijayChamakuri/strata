# ADR 0005: Faults and checking

Status: accepted

## Fault model

Every fault decision is drawn from the run's seed. A run has a fault window followed by a 2000 ms fault-free settle window: partitions heal, network faults stop, disks stop lying, armed power cuts fire and every crashed node restarts.

| Profile | Network | Nodes and disks |
|---------|---------|-----------------|
| `delay` | 1-30 ms delay only (the M2 behaviour; with no fault draws the random stream is unchanged) | none |
| `faults` | 2% drop, 2% duplicate, 1% delay spikes up to 10x (reordering), partitions | crashes with restarts, power cuts mid-write, torn writes and zero-filled tails |
| `fsync-lies` | as `faults` | as `faults`, plus 5% of `sync` calls return Ok without making data durable |
| `membership` | as `faults` | as `faults`, plus seeded membership changes (ADR 0006) |
| `topics` | as `faults` | as `faults`, plus producers, consumer group members and compaction (ADR 0007) |

- Partitions isolate one node, or all three, for 200-2000 ms. Since M5, two in three partitions that start while a leader exists isolate that leader, so a cut-off old leader is regularly asked to serve reads. They are applied at delivery time: a message whose sender and receiver are in different groups when it arrives is dropped. Messages to a crashed node are dropped.
- Crashes hit one node at a time. Half of them happen between steps. The other half arm a power cut that fails one of the node's next three mutating disk operations (an append keeps only a seeded prefix of its bytes) and crash the node then, or after 200 ms if it does no disk work. The node stays down for 100-1500 ms and restarts with `Raft::open` on the same disk and an empty KV that is rebuilt from applied entries.
- On crash, `SimDisk` keeps each file's synced bytes plus a seeded prefix of its unsynced bytes. Part of the remainder may be replaced by zeros (a zero-filled tail). Files whose creation was never synced disappear.

## Clients and history

Three clients each keep one operation outstanding: a put or a get on one of three keys, so operations conflict. Half of the operations are gets, and seven in eight while a partition is active (M5). Gets went through the Raft log in M3; since M4 they use read-index and clients retry (ADR 0006). A client sends to the node it believes is the leader and follows not-leader hints. An operation completes when the node that accepted it applies the matching entry; a get returns that node's KV value at apply time. An operation without an answer within 400-600 virtual ms is indeterminate: it may or may not have taken effect, and the client moves on. Duplicate entries for the same (client, op id) apply once.

## Checking

- After every millisecond with activity: election safety, log matching, committed entries never change or disappear, and every applied entry matches the first one applied at that index.
- At the end: a leader exists and every node's applied sequence is identical.
- The full history goes to `strata-check`, a Wing and Gong search with Lowe's memoization over a per-key register model. Keys are checked independently. An indeterminate put may take effect at any point after its call or never; an indeterminate get constrains nothing and is ignored. The search has a step budget (10 million steps per key), and an exhausted budget reports `Unknown` rather than hanging.
- Every failure names the seed, the profile and the first violated property; `run_seeds --from SEED --count 1` replays it.

## Injected bug

The cargo feature `injected-commit-without-majority` on `strata-raft` makes a leader commit an entry as soon as it appends it. A test compiled only with that feature (`crates/strata-sim/tests/injected.rs`, its own CI step) requires the `faults` profile to find a violation within 200 seeds. This bug is always labeled injected and never counted as found.

## Lying fsync

Raft's safety argument assumes an acknowledged sync is durable. Under `fsync-lies`, a node can forget its vote or entries it acknowledged, so violations are expected there. They measure exposure to a lying disk and are not Strata bugs. See `docs/design/failure-modes.md`.
