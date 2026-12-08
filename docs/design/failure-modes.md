# Failure modes

| Fault | What Strata does | Covered by |
|-------|------------------|------------|
| Message drop | Heartbeats resend AppendEntries; a rejected append is retried from the follower's hint; elections retry on timeout. | `faults` profile; `drop_loses_messages` |
| Duplicate message | Appends skip entries already present with the same term; vote and append responses are idempotent (vote set, `max` of match index). | `faults` profile; `duplicate_delivers_twice` |
| Reordering (delay spikes) | Stale responses are ignored by term; a stale append never truncates matching entries; the commit index never moves backwards. | `faults` profile; `delay_spikes_reorder_messages` |
| Partition | The minority side cannot commit; a stale leader keeps accepting writes that are never acknowledged and are truncated after the partition heals; a higher term makes it step down. | `faults` profile; `partition_and_down_drop_at_delivery_time` |
| Crash and restart | Hard state and log are synced before any dependent message is sent; on restart the node reloads them, rebuilds its KV from applied entries, and catches up from the leader. | `faults` profile; `hard_state_survives_reopen` |
| Torn write | A short or CRC-failing frame at the end of the last segment is truncated; a torn hard-state frame is dropped and the previous frame wins. | `faults` profile (power cuts); `torn_tail_of_last_segment_is_truncated`, `power_cut_tears_the_failing_write` |
| Zero-filled tail | The frame CRC covers the length, so zeros are never a valid record; an all-zero remainder of the last segment is truncated. | `faults` profile; `zero_filled_tail_is_truncated` |
| Stale leader | A client write to a stale leader completes only if that entry is later committed and applied; otherwise it times out as indeterminate. Reads go through the log, so a stale leader cannot answer them. | `faults` profile; linearizability check per run |
| Fsync lie | Not tolerated: Raft assumes acknowledged syncs are durable. A lying disk can lose a vote or acknowledged entries. That can lead to divergent applied entries, a follower the leader never repairs (its match index is higher than the entries the follower kept), or a log tail with several unsynced frames that recovery refuses to open as mid-log corruption. These outcomes are expected and are not counted as bugs. | `fsync-lies` profile, reported as a rate |
