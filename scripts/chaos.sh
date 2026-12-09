#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.local/bin:$PATH"

CLUSTER_NAME="${STRATA_KIND_CLUSTER:-strata-dev}"
KIND_IMAGE="${STRATA_KIND_IMAGE:-kindest/node:v1.37.0}"
CHAOS_MESH_VERSION="${CHAOS_MESH_VERSION:-2.8.9}"
DURATION="${CHAOS_DURATION_SECS:-300}"
SCENARIO="${1:-all}"
shift || true
OUT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

ORIG_CMD=("scripts/chaos.sh" "$SCENARIO")
if [[ -n "$OUT" ]]; then
  ORIG_CMD+=("--out" "$OUT")
fi
GIT_SHA=$(git rev-parse HEAD)
GIT_DIRTY=$([[ -n "$(git status --porcelain)" ]] && echo "true" || echo "false")

cleanup() {
  kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_cluster_ready() {
  local deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    local phase ready leader
    phase=$(kubectl get stratacluster strata -o jsonpath='{.status.phase}' 2>/dev/null || true)
    ready=$(kubectl get stratacluster strata -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)
    leader=$(kubectl get stratacluster strata -o jsonpath='{.status.currentLeader}' 2>/dev/null || true)
    if [[ "$phase" == "Ready" && "$ready" == "3" && -n "$leader" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for StrataCluster ready" >&2
  kubectl get stratacluster strata -o yaml >&2 || true
  kubectl get pods -o wide >&2 || true
  return 1
}

wait_injected() {
  local kind="$1"
  local name="$2"
  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    local conds
    conds=$(kubectl get "$kind" "$name" -o jsonpath='{.status.conditions[?(@.type=="AllInjected")].status}' 2>/dev/null || true)
    if [[ "$conds" == "True" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "chaos $kind/$name did not reach AllInjected=True" >&2
  kubectl describe "$kind" "$name" >&2 || true
  kubectl logs -n chaos-mesh -l app.kubernetes.io/component=chaos-daemon --tail=30 >&2 || true
  return 1
}

clear_chaos() {
  kubectl delete schedule,podchaos,networkchaos,iochaos --all --ignore-not-found --timeout=30s >/dev/null 2>&1 || true
}

start_load() {
  local prefix="$1"
  kubectl delete pod strata-loadgen --ignore-not-found --wait=true >/dev/null 2>&1 || true
  kubectl run strata-loadgen \
    --image=strata-operator:local \
    --image-pull-policy=IfNotPresent \
    --restart=Never \
    -- load \
      --service strata.default.svc.cluster.local:7101 \
      --cluster strata \
      --namespace default \
      --prefix "$prefix" \
      --clients 3 \
      --retry-ms 5000 \
      --keys 32 \
      --sleep-ms 30 \
      --allow-failed-writes >/dev/null
  kubectl wait --for=condition=Ready pod/strata-loadgen --timeout=60s >/dev/null
  sleep 3
}

stop_load() {
  kubectl exec strata-loadgen -- /usr/local/bin/strata-operator stop >/dev/null
  local deadline=$((SECONDS + 60))
  local phase=""
  while (( SECONDS < deadline )); do
    phase=$(kubectl get pod strata-loadgen -o jsonpath='{.status.phase}' 2>/dev/null || true)
    if [[ "$phase" == "Succeeded" || "$phase" == "Failed" ]]; then
      break
    fi
    sleep 1
  done
  local out
  out=$(kubectl logs strata-loadgen)
  kubectl delete pod strata-loadgen --ignore-not-found >/dev/null 2>&1 || true
  if [[ "$phase" != "Succeeded" ]]; then
    echo "loadgen failed (phase=$phase): $out" >&2
    return 1
  fi
  echo "$out"
}

mark_fault() {
  kubectl exec strata-loadgen -- /usr/local/bin/strata-operator mark-fault >/dev/null 2>&1 || true
}

run_leader_kill() {
  echo "==> chaos: leader-kill (${DURATION}s)" >&2
  start_load "chaos-leader-kill"
  local end=$((SECONDS + DURATION))
  local step=$((DURATION < 30 ? 10 : 30))
  while (( SECONDS < end )); do
    local leader
    leader=$(kubectl exec deploy/strata-operator -- /usr/local/bin/strata-operator leader-pod strata default 2>/dev/null || true)
    if [[ -n "$leader" ]]; then
      sed "s/TARGET_POD/$leader/g" chaos/leader-kill.yaml | kubectl apply -f - >/dev/null
      sleep 3
      kubectl delete podchaos strata-leader-kill --ignore-not-found >/dev/null
    fi
    local rem=$((end - SECONDS))
    local wait=$((step - 3))
    if (( wait > rem )); then wait=$rem; fi
    if (( wait > 0 )); then sleep "$wait"; fi
  done
  clear_chaos
  wait_cluster_ready
  stop_load
}

run_pod_kill() {
  echo "==> chaos: pod-kill (${DURATION}s)" >&2
  start_load "chaos-pod-kill"
  kubectl apply -f chaos/pod-kill.yaml >/dev/null
  sleep "$DURATION"
  clear_chaos
  wait_cluster_ready
  stop_load
}

run_pod_partition() {
  echo "==> chaos: pod-partition (${DURATION}s)" >&2
  start_load "chaos-pod-partition"
  local end=$((SECONDS + DURATION))
  local active=$((DURATION < 45 ? 10 : 25))
  local heal=$((DURATION < 45 ? 5 : 20))
  while (( SECONDS < end )); do
    kubectl delete networkchaos strata-pod-partition --ignore-not-found >/dev/null
    kubectl apply -f chaos/pod-partition.yaml >/dev/null
    wait_injected networkchaos strata-pod-partition
    mark_fault
    local rem=$((end - SECONDS))
    local w=$((active < rem ? active : rem))
    if (( w > 0 )); then sleep "$w"; fi
    kubectl delete networkchaos strata-pod-partition --ignore-not-found >/dev/null
    rem=$((end - SECONDS))
    w=$((heal < rem ? heal : rem))
    if (( w > 0 )); then sleep "$w"; fi
  done
  clear_chaos
  wait_cluster_ready
  stop_load
}

run_network_delay() {
  echo "==> chaos: network-delay (${DURATION}s)" >&2
  start_load "chaos-network-delay"
  kubectl apply -f chaos/network-delay.yaml >/dev/null
  wait_injected networkchaos strata-network-delay
  local end=$((SECONDS + DURATION))
  local tick=$((DURATION < 60 ? 10 : 60))
  while (( SECONDS < end )); do
    mark_fault
    local rem=$((end - SECONDS))
    local w=$((tick < rem ? tick : rem))
    if (( w > 0 )); then sleep "$w"; fi
  done
  clear_chaos
  wait_cluster_ready
  stop_load
}

run_io_latency() {
  echo "==> chaos: io-latency (${DURATION}s)" >&2
  start_load "chaos-io-latency"
  kubectl apply -f chaos/io-latency.yaml >/dev/null
  wait_injected iochaos strata-io-latency
  local end=$((SECONDS + DURATION))
  local tick=$((DURATION < 60 ? 10 : 60))
  while (( SECONDS < end )); do
    mark_fault
    local rem=$((end - SECONDS))
    local w=$((tick < rem ? tick : rem))
    if (( w > 0 )); then sleep "$w"; fi
  done
  clear_chaos
  wait_cluster_ready
  stop_load
}

echo "==> building container images" >&2
docker build -t strata:v1 . >&2
docker build --target operator -t strata-operator:local . >&2
IMAGE_DIGEST=$(docker image inspect strata:v1 --format '{{.Id}}')

echo "==> creating kind cluster $CLUSTER_NAME ($KIND_IMAGE)" >&2
kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER_NAME" --image "$KIND_IMAGE" --wait 120s >&2
kind load docker-image strata:v1 strata-operator:local --name "$CLUSTER_NAME" >&2

echo "==> installing Chaos Mesh v$CHAOS_MESH_VERSION via helm" >&2
helm repo add chaos-mesh https://charts.chaos-mesh.org --force-update >/dev/null 2>&1
helm repo update >/dev/null 2>&1
kubectl create namespace chaos-mesh >/dev/null

HELM_EXTRA_ARGS=()
TODA_OVERRIDE=""
ARCH_NOW=$(uname -m)
if [[ "$ARCH_NOW" == "arm64" || "$ARCH_NOW" == "aarch64" ]]; then
  # Chaos Mesh v2.8.9 bundles amd64 toda in its arm64 chaos-daemon image; layer official toda v0.5.0 arm64.
  TODA_TMP=$(mktemp -d)
  curl -fsSL "https://github.com/chaos-mesh/toda/releases/download/v0.5.0/toda-linux-arm64.tar.gz" -o "$TODA_TMP/toda.tgz"
  echo "ce169b2a64820973052e96d0af15aae54d81b399b97ca16fc2ce3d7ec9406846  $TODA_TMP/toda.tgz" | shasum -a 256 -c - >&2
  tar -xzf "$TODA_TMP/toda.tgz" -C "$TODA_TMP"
  cat > "$TODA_TMP/Dockerfile" <<EOF
FROM cr.chaos-mesh.dev/chaos-mesh/chaos-daemon:v${CHAOS_MESH_VERSION}
COPY toda /usr/local/bin/toda
EOF
  docker build -t "localhost/chaos-daemon:v${CHAOS_MESH_VERSION}-arm64" "$TODA_TMP" >&2
  rm -rf "$TODA_TMP"
  kind load docker-image "localhost/chaos-daemon:v${CHAOS_MESH_VERSION}-arm64" --name "$CLUSTER_NAME" >&2
  HELM_EXTRA_ARGS+=(
    --set chaosDaemon.image.registry=localhost
    --set chaosDaemon.image.repository=chaos-daemon
    --set "chaosDaemon.image.tag=v${CHAOS_MESH_VERSION}-arm64"
  )
  TODA_OVERRIDE="v0.5.0 (arm64)"
fi

helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh \
  --version "$CHAOS_MESH_VERSION" \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock \
  --set controllerManager.replicaCount=1 \
  --set dnsServer.create=false \
  --set dashboard.create=false \
  "${HELM_EXTRA_ARGS[@]}" \
  --wait --timeout 180s >&2

kubectl apply -f deploy/k8s/crd.yaml >&2
kubectl apply -f deploy/k8s/operator.yaml >&2
kubectl rollout status deploy/strata-operator --timeout=120s >&2
kubectl apply -f deploy/k8s/cluster.yaml >&2
wait_cluster_ready

RESULTS="{}"
add_result() {
  local name="$1"
  local payload="$2"
  RESULTS=$(python3 -c 'import sys,json; r=json.loads(sys.argv[1]); r[sys.argv[2]]=json.loads(sys.argv[3]); print(json.dumps(r))' "$RESULTS" "$name" "$payload")
}

run_one() {
  local name="$1"
  local res
  case "$name" in
    leader-kill) res=$(run_leader_kill) ;;
    pod-kill) res=$(run_pod_kill) ;;
    pod-partition) res=$(run_pod_partition) ;;
    network-delay) res=$(run_network_delay) ;;
    io-latency) res=$(run_io_latency) ;;
    *) echo "unknown scenario: $name" >&2; exit 2 ;;
  esac
  echo "    result ($name): $res" >&2
  add_result "$name" "$res"
}

if [[ "$SCENARIO" == "all" ]]; then
  for s in leader-kill pod-kill pod-partition network-delay io-latency; do
    run_one "$s"
  done
else
  run_one "$SCENARIO"
fi

KIND_VER=$(kind version)
K8S_VER=$(kubectl version -o json | python3 -c 'import sys,json; print(json.load(sys.stdin)["serverVersion"]["gitVersion"])')
OS_NAME=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH_NAME=$(uname -m)
if [[ "$OS_NAME" == "darwin" ]]; then
  CPU_NAME=$(sysctl -n machdep.cpu.brand_string)
  LABEL="Mac development check on kind"
else
  CPU_NAME=$(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | sed 's/^ //')
  LABEL="Linux check on kind"
fi

REPORT=$(python3 - "$SCENARIO" "$DURATION" "$CHAOS_MESH_VERSION" "$TODA_OVERRIDE" "$GIT_SHA" "$GIT_DIRTY" "$IMAGE_DIGEST" "$KIND_VER" "$K8S_VER" "$OS_NAME" "$ARCH_NAME" "$CPU_NAME" "$LABEL" "$RESULTS" "${ORIG_CMD[@]}" <<'PY'
import json, sys
scenario, dur, cm_ver, toda_ov, sha, dirty, digest, kind_v, k8s_v, os_n, arch_n, cpu_n, label, results = sys.argv[1:15]
cmd = sys.argv[15:]
out = {
    "command": cmd,
    "git_sha": sha,
    "git_dirty": dirty == "true",
    "image_digest": digest,
    "kind_version": kind_v,
    "kubernetes_version": k8s_v,
    "chaos_mesh_version": cm_ver,
    "chaos_daemon_toda_override": toda_ov or None,
    "duration_secs_per_scenario": int(dur),
    "os": os_n,
    "arch": arch_n,
    "cpu": cpu_n,
    "label": label,
    "scenario": scenario,
    "scenarios": json.loads(results),
}
print(json.dumps(out, indent=2))
PY
)

if [[ -n "$OUT" ]]; then
  mkdir -p "$(dirname "$OUT")"
  printf '%s\n' "$REPORT" > "$OUT"
  echo "wrote $OUT" >&2
fi
printf '%s\n' "$REPORT"
