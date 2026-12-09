#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.local/bin:$PATH"

CLUSTER_NAME="${STRATA_KIND_CLUSTER:-strata-dev}"
KIND_IMAGE="${STRATA_KIND_IMAGE:-kindest/node:v1.37.0}"
UPGRADE_FROM="${STRATA_UPGRADE_FROM:-}"
MODE="${1:-all}"
shift || true
OUT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --out) OUT="$2"; shift 2 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

ORIG_CMD=("scripts/e2e.sh" "$MODE")
if [[ -n "$UPGRADE_FROM" ]]; then
  ORIG_CMD=("STRATA_UPGRADE_FROM=$UPGRADE_FROM" "${ORIG_CMD[@]}")
fi
if [[ -n "$OUT" ]]; then
  ORIG_CMD+=("--out" "$OUT")
fi

cleanup() {
  kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_cluster_ready() {
  local want_replicas="$1"
  local want_image="${2:-}"
  local deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    local phase ready leader
    phase=$(kubectl get stratacluster strata -o jsonpath='{.status.phase}' 2>/dev/null || true)
    ready=$(kubectl get stratacluster strata -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)
    leader=$(kubectl get stratacluster strata -o jsonpath='{.status.currentLeader}' 2>/dev/null || true)
    local pods_ok=1
    if [[ -n "$want_image" ]]; then
      local imgs count
      imgs=$(kubectl get pods -l strata.io/cluster=strata -o jsonpath='{range .items[*]}{.spec.containers[0].image}{"\n"}{end}' 2>/dev/null || true)
      count=$(echo "$imgs" | grep -cx "$want_image" || true)
      if [[ "$count" != "$want_replicas" ]]; then
        pods_ok=0
      fi
    fi
    local pod_count
    pod_count=$(kubectl get pods -l strata.io/cluster=strata --no-headers 2>/dev/null | wc -l | tr -d ' ')
    if [[ "$phase" == "Ready" && "$ready" == "$want_replicas" && -n "$leader" && "$pod_count" == "$want_replicas" && "$pods_ok" == "1" ]]; then
      return 0
    fi
    sleep 1
  done
  echo "timed out waiting for StrataCluster ready (replicas=$want_replicas image=$want_image)" >&2
  kubectl get stratacluster strata -o yaml >&2 || true
  kubectl get pods -o wide >&2 || true
  kubectl logs deploy/strata-operator --tail=50 >&2 || true
  return 1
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
      --keys 16 \
      --sleep-ms 25 >/dev/null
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

run_upgrade() {
  echo "==> e2e: rolling upgrade under load" >&2
  start_load "upgrade"
  kubectl patch stratacluster strata --type=merge -p '{"spec":{"image":"strata:v2"}}' >/dev/null
  wait_cluster_ready 3 "strata:v2"
  stop_load
}

run_scale() {
  echo "==> e2e: scale 3 -> 5 -> 3 under load" >&2
  start_load "scale"
  kubectl patch stratacluster strata --type=merge -p '{"spec":{"replicas":5}}' >/dev/null
  wait_cluster_ready 5
  sleep 3
  kubectl patch stratacluster strata --type=merge -p '{"spec":{"replicas":3}}' >/dev/null
  wait_cluster_ready 3
  stop_load
}

run_replace() {
  echo "==> e2e: node replacement with deleted PVC under load" >&2
  local old_id new_id
  old_id=$(kubectl exec deploy/strata-operator -- /usr/local/bin/strata-operator pod-id strata-2.strata-peers.default.svc.cluster.local:7101)
  start_load "replace"
  kubectl delete pvc data-strata-2 --wait=false >/dev/null
  kubectl delete pod strata-2 >/dev/null
  local deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    new_id=$(kubectl exec deploy/strata-operator -- /usr/local/bin/strata-operator pod-id strata-2.strata-peers.default.svc.cluster.local:7101 2>/dev/null || true)
    if [[ -n "$new_id" && "$new_id" != "$old_id" ]]; then
      break
    fi
    sleep 1
  done
  if [[ -z "${new_id:-}" || "$new_id" == "$old_id" ]]; then
    echo "replacement failed: strata-2 kept old id $old_id" >&2
    kubectl logs deploy/strata-operator --tail=50 >&2 || true
    return 1
  fi
  wait_cluster_ready 3
  local result
  result=$(stop_load)
  python3 -c 'import sys,json; d=json.loads(sys.argv[1]); d["old_node_id"]=int(sys.argv[2]); d["new_node_id"]=int(sys.argv[3]); print(json.dumps(d))' "$result" "$old_id" "$new_id"
}

echo "==> building container images" >&2
docker build -t strata:v2 . >&2
if [[ -n "$UPGRADE_FROM" ]]; then
  git archive "$UPGRADE_FROM" | docker build -t strata:v1 - >&2
else
  docker tag strata:v2 strata:v1
fi
docker build --target operator -t strata-operator:local . >&2
IMAGE_DIGEST=$(docker image inspect strata:v2 --format '{{.Id}}')
FROM_SHA=$(git rev-parse "${UPGRADE_FROM:-HEAD}^{commit}")
FROM_DIGEST=$(docker image inspect strata:v1 --format '{{.Id}}')

echo "==> creating kind cluster $CLUSTER_NAME ($KIND_IMAGE)" >&2
kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER_NAME" --image "$KIND_IMAGE" --wait 120s >&2
kind load docker-image strata:v1 strata:v2 strata-operator:local --name "$CLUSTER_NAME" >&2

kubectl apply -f deploy/k8s/crd.yaml >&2
kubectl apply -f deploy/k8s/operator.yaml >&2
kubectl rollout status deploy/strata-operator --timeout=120s >&2
kubectl apply -f deploy/k8s/cluster.yaml >&2
wait_cluster_ready 3 "strata:v1"

RESULTS="{}"
add_result() {
  local name="$1"
  local payload="$2"
  RESULTS=$(python3 -c 'import sys,json; r=json.loads(sys.argv[1]); r[sys.argv[2]]=json.loads(sys.argv[3]); print(json.dumps(r))' "$RESULTS" "$name" "$payload")
}

case "$MODE" in
  upgrade)
    res=$(run_upgrade)
    add_result "upgrade" "$res"
    ;;
  scale)
    res=$(run_scale)
    add_result "scale" "$res"
    ;;
  replace)
    res=$(run_replace)
    add_result "replace" "$res"
    ;;
  all)
    res=$(run_upgrade)
    add_result "upgrade" "$res"
    res=$(run_scale)
    add_result "scale" "$res"
    res=$(run_replace)
    add_result "replace" "$res"
    ;;
  *)
    echo "usage: scripts/e2e.sh upgrade|scale|replace|all [--out PATH]" >&2
    exit 2
    ;;
esac

GIT_SHA=$(git rev-parse HEAD)
GIT_DIRTY=$([[ -n "$(git status --porcelain)" ]] && echo "true" || echo "false")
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

REPORT=$(python3 - "$MODE" "$GIT_SHA" "$GIT_DIRTY" "$IMAGE_DIGEST" "$FROM_SHA" "$FROM_DIGEST" "$KIND_VER" "$K8S_VER" "$OS_NAME" "$ARCH_NAME" "$CPU_NAME" "$LABEL" "$RESULTS" "${ORIG_CMD[@]}" <<'PY'
import json, sys
mode, sha, dirty, digest, from_sha, from_digest, kind_v, k8s_v, os_n, arch_n, cpu_n, label, results = sys.argv[1:14]
cmd = sys.argv[14:]
res = json.loads(results)
out = {
    "command": cmd,
    "git_sha": sha,
    "git_dirty": dirty == "true",
    "image_digest": digest,
    "upgrade_from": {"git_sha": from_sha, "image_digest": from_digest},
    "kind_version": kind_v,
    "kubernetes_version": k8s_v,
    "os": os_n,
    "arch": arch_n,
    "cpu": cpu_n,
    "label": label,
    "mode": mode,
    "scenarios": res,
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
