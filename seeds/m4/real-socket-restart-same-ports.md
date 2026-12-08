# Real-socket find: a node restarted on the same ports never caught up

- Found by: `crates/strata-server/tests/real_cluster.rs` (real TCP), while building M4. Not a simulator seed.
- Property violated: liveness. The restarted node stayed at its old applied index and kept starting elections, while the leader never stepped down.
- Root cause: `ClusterNode::stop` aborted the server task, but tonic serves each accepted connection in its own task, so peers kept sending over live HTTP/2 connections to the stopped node's old peer service, which answered "node stopped". The restarted node on the same ports received nothing.
- Fix: commit c07dd3d. `stop` ends the node loop first, then shuts both servers down gracefully, which closes existing connections so peers reconnect to the new process.
- Scope: in-process stop and restart. A process killed with SIGKILL loses its connections with it.
- Regression test: `node_restarted_on_the_same_ports_catches_up`. Before the fix it timed out waiting for the restarted node to catch up; it now passes.
