# Usage

Cluster setup, configuration, Kubernetes deployment, and local observability for Strata. See [README](../README.md) for install, architecture, and single-node quickstart.

## Run a 3-node cluster

Run each node in its own terminal. `STRATA_PEER_ADDR` defaults to the node's own entry in `STRATA_PEERS`.

```sh
STRATA_NODE_ID=1 STRATA_CLIENT_ADDR=127.0.0.1:7101 STRATA_DATA_DIR=./data/node-1 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
STRATA_NODE_ID=2 STRATA_CLIENT_ADDR=127.0.0.1:7102 STRATA_DATA_DIR=./data/node-2 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
STRATA_NODE_ID=3 STRATA_CLIENT_ADDR=127.0.0.1:7103 STRATA_DATA_DIR=./data/node-3 STRATA_PEERS=1=127.0.0.1:7111,2=127.0.0.1:7112,3=127.0.0.1:7113 cargo run -p strata-raftlog-server -- serve
cargo run -p strata-raftlog-server -- kv put 127.0.0.1:7101 color blue
cargo run -p strata-raftlog-server -- kv get 127.0.0.1:7101 color
cargo run -p strata-raftlog-server -- topic create 127.0.0.1:7101 orders 3 delete
cargo run -p strata-raftlog-server -- produce 127.0.0.1:7101 orders user-7 hello
cargo run -p strata-raftlog-server -- consume 127.0.0.1:7101 billing orders
```

`produce` prints the partition and offset. `consume` joins group `billing`, prints every record the group has not committed yet as `partition offset key value`, commits, and leaves. A topic created with `compact` keeps only the newest record per key in closed segments.

A node that is not the leader answers with the leader's id; send the command to that node's client port (`710N`). `strata members ADDR ID=PEER_ADDR,...` changes the voters.

## Environment variables

`strata serve` reads the following variables (see [`.env.example`](../.env.example)):

- `STRATA_NODE_ID`: node id (default `1`, or `auto` with `STRATA_POD_NAME`).
- `STRATA_CLIENT_ADDR`: client gRPC listen address (default `127.0.0.1:7101`).
- `STRATA_CLIENT_TOKEN`: optional shared bearer token required on client gRPC RPCs; the CLI reads the same variable ([ADR 0010](adr/0010-client-token.md)).
- `STRATA_DATA_DIR`: data directory (default `./data/node-1`).
- `STRATA_FSYNC`: `always` or `never` (default `always`).
- `STRATA_METRICS_ADDR`: Prometheus listener address (default `127.0.0.1:9201`–`9203` by node id, or `off`).
- `OTEL_EXPORTER_OTLP_ENDPOINT`: optional OpenTelemetry exporter endpoint (off by default).
- `STRATA_PEERS`: cluster peer map (`1=host:port,2=host:port,3=host:port`); without it, `serve` runs the single-node log.
- `STRATA_PEER_ADDR`: peer gRPC listen address (defaults to this node's entry in `STRATA_PEERS`).
- `STRATA_CLIENT_SERVICE`: client service DNS name used in Kubernetes mode.
- `STRATA_GROUP_COMMIT`: `on` or `off` (default `on`).
- `STRATA_CATCH_UP_ENTRIES`: log entries the leader always keeps behind each snapshot (default `5000`).
- `STRATA_MAX_PINNED_ENTRIES`: most log entries the leader keeps for a follower installing a snapshot (default `1000000`).

## Run on Kubernetes

Build and load images into kind (`strata-dev`), install the CRD and operator, and create a 3-node `StrataCluster`:

```sh
docker build -t strata:v1 .
docker build --target operator -t strata-operator:local .
kind create cluster --name strata-dev --image kindest/node:v1.37.0
kind load docker-image strata:v1 strata-operator:local --name strata-dev
kubectl apply -f deploy/k8s/crd.yaml -f deploy/k8s/operator.yaml -f deploy/k8s/cluster.yaml
scripts/e2e.sh upgrade
```

Manifests live in [`deploy/k8s/`](../deploy/k8s/); see [operations runbook](runbook.md) for recovery and upgrades.

## Local observability stack

Start a 3-node cluster with Prometheus on `9093`, Grafana on `3500`, and internal Tempo:

```sh
docker compose up -d
```
