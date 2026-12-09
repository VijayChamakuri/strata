# Break-it challenge

Report a reproducible linearizability violation, a lost acknowledged write, or a change to an already committed Raft entry. Use a simulator seed or a script against the [documented cluster setup](../README.md#run-a-3-node-cluster). Include the commit tested and the configuration and commands needed to replay the failure.

Disks that acknowledge a sync and then lose the synced bytes are outside scope. The [`fsync-lies` profile](../results/m3/fsync-lies-0-999.json) records the expected failures under that assumption.

Open a [GitHub issue](https://github.com/VijayChamakuri/strata/issues/new?template=break-it.yml) with the seed or script and the `strata-check` output from the run. For a simulator seed, include the profile and virtual run duration. For a script, include the operation history or logs that identify the lost write or changed entry.

Confirmed reports are credited in [Bugs the simulator found](bugs-found.md).
