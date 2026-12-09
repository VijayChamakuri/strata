#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
AWS_PROFILE="${AWS_PROFILE:-conductor}"
AWS_REGION="${AWS_REGION:-us-east-2}"
INSTANCE_TYPE="i4i.xlarge"
ETCD_VERSION="v3.7.4"
ETCD_SHA256="a0d47d07d081c12611fe69dc81a16ae8dd758401c0fe3a83d508823a1dac558e"
REDPANDA_VERSION="v26.3.1"
REDPANDA_PKG_VER="26.3.1-1"
WARMUP_S="${STRATA_M7_WARMUP_S:-10}"
MEASURE_S="${STRATA_M7_MEASURE_S:-60}"
CONSUME_RATE="${STRATA_M7_CONSUME_RATE:-1000}"
RECOVERY_KILLS="${STRATA_M7_RECOVERY_KILLS:-20}"
RESUME="${STRATA_M7_RESUME:-0}"

need_file() {
  [ "$RESUME" != "1" ] || [ ! -f "${ROOT}/results/m7/$1" ]
}

if [ -z "${STRATA_M7_MAX_USD:-}" ]; then
  echo "error: STRATA_M7_MAX_USD must be set before running cloud benchmarks" >&2
  exit 1
fi

python3 - "$STRATA_M7_MAX_USD" <<'PY'
import sys
val = float(sys.argv[1])
if val <= 0:
    raise SystemExit("error: STRATA_M7_MAX_USD must be positive")
PY

QUOTA=$(aws service-quotas get-service-quota \
  --service-code ec2 \
  --quota-code L-1216C47A \
  --region "$AWS_REGION" \
  --profile "$AWS_PROFILE" \
  --query 'Quota.Value' \
  --output text)
if python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) >= 16.0 else 1)" "$QUOTA"; then
  echo "EC2 vCPU quota in ${AWS_REGION}: ${QUOTA} (>= 16 required)"
else
  echo "error: EC2 vCPU quota (${QUOTA}) is below required 16 vCPUs in ${AWS_REGION}" >&2
  exit 1
fi

HOURLY_USD=$(AWS_PROFILE="$AWS_PROFILE" AWS_REGION="$AWS_REGION" "${ROOT}/scripts/m7-cost.sh" --hourly)
MAX_SECONDS=$(python3 - "$STRATA_M7_MAX_USD" "$HOURLY_USD" <<'PY'
import sys
cap = float(sys.argv[1])
hourly = float(sys.argv[2])
# Reserve 20% budget headroom so destroy always finishes below the dollar cap.
secs = int((cap / hourly) * 3600.0 * 0.80)
if secs < 300:
    raise SystemExit(f"error: cap ${cap:.2f} at ${hourly:.4f}/hr gives only {secs}s (<300s minimum)")
print(secs)
PY
)
echo "Cost guard active: cap=\$${STRATA_M7_MAX_USD}, hourly=\$${HOURLY_USD}/hr, time cap=${MAX_SECONDS}s"

TMPDIR_M7=$(mktemp -d "${TMPDIR:-/tmp}/strata-m7.XXXXXX")
TF_APPLIED=0
CLEANED=0
WATCHDOG_PID=""
SELF_PID=$$
C_PUB=""
START_EPOCH=$(date +%s)

cleanup() {
  if [ "$CLEANED" -eq 1 ]; then
    return
  fi
  CLEANED=1
  trap - EXIT INT TERM
  if [ -n "$WATCHDOG_PID" ]; then
    kill "$WATCHDOG_PID" 2>/dev/null || true
    wait "$WATCHDOG_PID" 2>/dev/null || true
  fi
  if [ -n "$C_PUB" ] && [ -f "${TMPDIR_M7}/id_ed25519" ]; then
    mkdir -p "${ROOT}/results/m7"
    scp "${SSH_OPTS[@]}" "ubuntu@${C_PUB}:/data/results/*.json" "${ROOT}/results/m7/" 2>/dev/null || true
  fi
  if [ "$TF_APPLIED" -eq 1 ]; then
    echo "Destroying AWS resources in deploy/aws..."
    if ! terraform -chdir="${ROOT}/deploy/aws" destroy -input=false -auto-approve; then
      sleep 10
      terraform -chdir="${ROOT}/deploy/aws" destroy -input=false -auto-approve || true
    fi
  fi
  END_EPOCH=$(date +%s)
  ELAPSED_S=$((END_EPOCH - START_EPOCH))
  python3 - "$ELAPSED_S" "$HOURLY_USD" <<'PY' || true
import sys
secs = int(sys.argv[1])
hourly = float(sys.argv[2])
est = (secs / 3600.0) * hourly
print(f"Cloud run wall time: {secs}s ({secs/60.0:.1f} min), estimated compute+disk cost: ${est:.2f}")
PY
  rm -rf "$TMPDIR_M7"
}
trap cleanup EXIT INT TERM

(
  sleep "$MAX_SECONDS"
  echo "error: time cap of ${MAX_SECONDS}s reached (cap \$${STRATA_M7_MAX_USD}); aborting and destroying resources" >&2
  kill -TERM "$SELF_PID" 2>/dev/null || true
) &
WATCHDOG_PID=$!

OPERATOR_IP=$(curl -fsSL https://checkip.amazonaws.com | tr -d '[:space:]')
export TF_VAR_operator_cidr="${OPERATOR_IP}/32"
export TF_VAR_aws_profile="$AWS_PROFILE"
export TF_VAR_aws_region="$AWS_REGION"

ssh-keygen -t ed25519 -N "" -f "${TMPDIR_M7}/id_ed25519" -q
export TF_VAR_ssh_public_key
TF_VAR_ssh_public_key=$(cat "${TMPDIR_M7}/id_ed25519.pub")

SSH_OPTS=(
  -i "${TMPDIR_M7}/id_ed25519"
  -o StrictHostKeyChecking=no
  -o UserKnownHostsFile=/dev/null
  -o BatchMode=yes
  -o ConnectTimeout=10
  -o ServerAliveInterval=15
)

run_ssh() {
  local host="$1"
  shift
  ssh "${SSH_OPTS[@]}" "ubuntu@${host}" "$@"
}

run_ssh_script() {
  local host="$1"
  shift
  local quoted=""
  local arg
  for arg in "$@"; do
    quoted+=" $(printf '%q' "$arg")"
  done
  ssh "${SSH_OPTS[@]}" "ubuntu@${host}" "bash -s --${quoted}"
}

TF_APPLIED=1
terraform -chdir="${ROOT}/deploy/aws" init -input=false
terraform -chdir="${ROOT}/deploy/aws" apply -input=false -auto-approve

TF_OUT=$(terraform -chdir="${ROOT}/deploy/aws" output -json)
S1_PUB=$(echo "$TF_OUT" | jq -r '.server_public_ips.value[0]')
S2_PUB=$(echo "$TF_OUT" | jq -r '.server_public_ips.value[1]')
S3_PUB=$(echo "$TF_OUT" | jq -r '.server_public_ips.value[2]')
C_PUB=$(echo "$TF_OUT" | jq -r '.client_public_ip.value')
S1_PRIV=$(echo "$TF_OUT" | jq -r '.server_private_ips.value[0]')
S2_PRIV=$(echo "$TF_OUT" | jq -r '.server_private_ips.value[1]')
S3_PRIV=$(echo "$TF_OUT" | jq -r '.server_private_ips.value[2]')
C_PRIV=$(echo "$TF_OUT" | jq -r '.client_private_ip.value')

echo "Instances ready: servers=${S1_PRIV},${S2_PRIV},${S3_PRIV} client=${C_PRIV}"

wait_host() {
  local host="$1"
  for _ in $(seq 1 60); do
    if run_ssh "$host" "test -f /data/.nvme-ready" >/dev/null 2>&1; then
      return 0
    fi
    sleep 5
  done
  echo "error: timed out waiting for SSH and NVMe mount on ${host}" >&2
  return 1
}

PIDS=()
for h in "$S1_PUB" "$S2_PUB" "$S3_PUB" "$C_PUB"; do
  wait_host "$h" &
  PIDS+=($!)
done
for pid in "${PIDS[@]}"; do
  wait "$pid"
done

scp "${SSH_OPTS[@]}" "${TMPDIR_M7}/id_ed25519" "ubuntu@${C_PUB}:/home/ubuntu/.ssh/m7_key"
run_ssh "$C_PUB" "chmod 600 /home/ubuntu/.ssh/m7_key"

GIT_SHA=$(git -C "$ROOT" rev-parse HEAD)
GIT_DIRTY=$([ -n "$(git -C "$ROOT" status --porcelain)" ] && echo "true" || echo "false")
RUST_CHANNEL=$(awk -F'"' '/^channel[[:space:]]*=/{print $2; exit}' "${ROOT}/rust-toolchain.toml")
git -C "$ROOT" archive --format=tar.gz HEAD > "${TMPDIR_M7}/strata.tar.gz"
scp "${SSH_OPTS[@]}" "${TMPDIR_M7}/strata.tar.gz" "ubuntu@${C_PUB}:/data/strata.tar.gz"

install_server() {
  local host="$1"
  run_ssh_script "$host" "$ETCD_VERSION" "$ETCD_SHA256" "$REDPANDA_PKG_VER" <<'REMOTE'
set -euo pipefail
ETCD_VER="$1"
ETCD_SHA="$2"
RP_VER="$3"
sudo apt-get update -qq
sudo apt-get install -y -qq curl tar ca-certificates gnupg jq
curl -fsSL "https://github.com/etcd-io/etcd/releases/download/${ETCD_VER}/etcd-${ETCD_VER}-linux-amd64.tar.gz" -o /tmp/etcd.tar.gz
echo "${ETCD_SHA}  /tmp/etcd.tar.gz" | sha256sum -c -
tar -xzf /tmp/etcd.tar.gz -C /tmp
sudo install -m 0755 "/tmp/etcd-${ETCD_VER}-linux-amd64/etcd" /usr/local/bin/etcd
sudo install -m 0755 "/tmp/etcd-${ETCD_VER}-linux-amd64/etcdctl" /usr/local/bin/etcdctl
rm -rf /tmp/etcd.tar.gz "/tmp/etcd-${ETCD_VER}-linux-amd64"

curl -fsSL --tlsv1.2 https://linux.pkg.redpanda.com/setup-redpanda.deb.sh | sudo bash
sudo apt-get install -y -qq "redpanda=${RP_VER}" "redpanda-rpk=${RP_VER}" "redpanda-tuner=${RP_VER}"
sudo systemctl stop redpanda redpanda-tuner 2>/dev/null || true
sudo systemctl disable redpanda redpanda-tuner 2>/dev/null || true
REMOTE
}

build_client() {
  run_ssh_script "$C_PUB" "$RUST_CHANNEL" <<'REMOTE'
set -euo pipefail
RUST_VER="$1"
sudo apt-get update -qq
sudo apt-get install -y -qq build-essential pkg-config curl git jq
if [ ! -x "$HOME/.cargo/bin/cargo" ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain "$RUST_VER" --profile minimal
fi
export PATH="$HOME/.cargo/bin:$PATH"
rm -rf /data/src
mkdir -p /data/src /data/results
tar -xzf /data/strata.tar.gz -C /data/src
cd /data/src
cargo build --release -p strata-server --bin strata -p strata-bench --bin strata-bench
sudo install -m 0755 target/release/strata /usr/local/bin/strata
sudo install -m 0755 target/release/strata-bench /usr/local/bin/strata-bench
REMOTE
}

PIDS=()
build_client &
PIDS+=($!)
for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
  install_server "$h" &
  PIDS+=($!)
done
for pid in "${PIDS[@]}"; do
  wait "$pid"
done

run_ssh_script "$C_PUB" "$S1_PRIV" "$S2_PRIV" "$S3_PRIV" <<'REMOTE'
set -euo pipefail
for ip in "$1" "$2" "$3"; do
  scp -i /home/ubuntu/.ssh/m7_key -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
    /usr/local/bin/strata "ubuntu@${ip}:/tmp/strata"
  ssh -i /home/ubuntu/.ssh/m7_key -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
    "ubuntu@${ip}" "sudo install -m 0755 /tmp/strata /usr/local/bin/strata && rm -f /tmp/strata"
done
REMOTE

DISK_DESC="1x937GB local NVMe ext4 (noatime)"
STRATA_ENDPOINTS="${S1_PRIV}:7101,${S2_PRIV}:7101,${S3_PRIV}:7101"
STRATA_PEERS="1=${S1_PRIV}:7111,2=${S2_PRIV}:7111,3=${S3_PRIV}:7111"
ETCD_ENDPOINTS="${S1_PRIV}:2379,${S2_PRIV}:2379,${S3_PRIV}:2379"
ETCD_CLUSTER="node1=http://${S1_PRIV}:2380,node2=http://${S2_PRIV}:2380,node3=http://${S3_PRIV}:2380"
RP_ENDPOINTS="${S1_PRIV}:9092,${S2_PRIV}:9092,${S3_PRIV}:9092"

setup_strata_node() {
  local host="$1" id="$2" priv="$3"
  run_ssh_script "$host" "$id" "$priv" "$STRATA_PEERS" <<'REMOTE'
set -euo pipefail
ID="$1"
PRIV="$2"
PEERS="$3"
sudo tee /usr/local/bin/start-strata.sh >/dev/null <<EOF
#!/usr/bin/env bash
set -euo pipefail
mkdir -p /data/strata
nohup env \
  STRATA_NODE_ID=${ID} \
  STRATA_CLIENT_ADDR=${PRIV}:7101 \
  STRATA_PEER_ADDR=${PRIV}:7111 \
  STRATA_PEERS=${PEERS} \
  STRATA_DATA_DIR=/data/strata \
  STRATA_FSYNC=always \
  STRATA_GROUP_COMMIT=on \
  STRATA_METRICS_ADDR=off \
  /usr/local/bin/strata serve >/tmp/strata.log 2>&1 </dev/null &
echo \$! > /tmp/strata.pid
EOF
sudo chmod +x /usr/local/bin/start-strata.sh
REMOTE
}

setup_etcd_node() {
  local host="$1" id="$2" priv="$3"
  run_ssh_script "$host" "$id" "$priv" "$ETCD_CLUSTER" <<'REMOTE'
set -euo pipefail
ID="$1"
PRIV="$2"
CLUSTER="$3"
sudo tee /usr/local/bin/start-etcd.sh >/dev/null <<EOF
#!/usr/bin/env bash
set -euo pipefail
mkdir -p /data/etcd
nohup /usr/local/bin/etcd \
  --name "node${ID}" \
  --data-dir /data/etcd \
  --listen-client-urls "http://${PRIV}:2379" \
  --advertise-client-urls "http://${PRIV}:2379" \
  --listen-peer-urls "http://${PRIV}:2380" \
  --initial-advertise-peer-urls "http://${PRIV}:2380" \
  --initial-cluster "${CLUSTER}" \
  --initial-cluster-token strata-m7-etcd \
  --initial-cluster-state new \
  >/tmp/etcd.log 2>&1 </dev/null &
echo \$! > /tmp/etcd.pid
EOF
sudo chmod +x /usr/local/bin/start-etcd.sh
REMOTE
}

stop_service_pid() {
  local host="$1" svc="$2"
  run_ssh "$host" "if [ -f /tmp/${svc}.pid ]; then sudo kill -9 \$(cat /tmp/${svc}.pid) 2>/dev/null || true; rm -f /tmp/${svc}.pid; fi"
}

run_ssh_script "$C_PUB" "$S1_PRIV" "$S2_PRIV" "$S3_PRIV" <<'REMOTE'
set -euo pipefail
mkdir -p /tmp/ssh-mux
for ip in "$1" "$2" "$3"; do
  ssh -fNM -S "/tmp/ssh-mux/${ip}" -i /home/ubuntu/.ssh/m7_key \
    -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
    -o ServerAliveInterval=15 "ubuntu@${ip}" >/dev/null 2>&1 </dev/null
done
cat >/tmp/m7-kill.sh <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
SVC="$1"
IP="${2%%:*}"
ssh -S "/tmp/ssh-mux/${IP}" -i /home/ubuntu/.ssh/m7_key \
  -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
  "ubuntu@${IP}" "sudo kill -9 \$(cat /tmp/${SVC}.pid)"
EOF
cat >/tmp/m7-restart.sh <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
SVC="$1"
IP="${2%%:*}"
PORT="${2##*:}"
ssh -S "/tmp/ssh-mux/${IP}" -i /home/ubuntu/.ssh/m7_key \
  -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
  "ubuntu@${IP}" "/usr/local/bin/start-${SVC}.sh"
for _ in $(seq 1 60); do
  if bash -c "echo >/dev/tcp/${IP}/${PORT}" 2>/dev/null; then
    exit 0
  fi
  sleep 0.2
done
echo "error: ${SVC} on ${IP}:${PORT} did not restart in time" >&2
exit 1
EOF
chmod +x /tmp/m7-kill.sh /tmp/m7-restart.sh
REMOTE

echo "=== Phase 1/3: Strata ==="
setup_strata_node "$S1_PUB" 1 "$S1_PRIV"
setup_strata_node "$S2_PUB" 2 "$S2_PRIV"
setup_strata_node "$S3_PUB" 3 "$S3_PRIV"

reset_strata() {
  for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
    stop_service_pid "$h" strata
  done
  sleep 1
  for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
    run_ssh "$h" "rm -rf /data/strata && /usr/local/bin/start-strata.sh"
  done
  sleep 3
}

reset_etcd() {
  for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
    stop_service_pid "$h" etcd
  done
  sleep 1
  for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
    run_ssh "$h" "rm -rf /data/etcd && /usr/local/bin/start-etcd.sh"
  done
  sleep 5
}

STRATA_SETTINGS='{"fsync":"always","group_commit":"on","metrics":"off","tracing":"off","nodes":3}'
if need_file strata-kv-write-c1.json || need_file strata-kv-write-c16.json || need_file strata-kv-write-c64.json || need_file strata-kv-read-c16.json || need_file strata-kv-read-c64.json || need_file strata-log-produce-c1.json || need_file strata-log-produce-c16.json; then
  reset_strata
  run_ssh_script "$C_PUB" "$STRATA_ENDPOINTS" "$GIT_SHA" "$GIT_DIRTY" "$STRATA_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; DIRTY="$3"; CFG="$4"; ITYPE="$5"; REG="$6"; DISK="$7"; W="$8"; M="$9"
export STRATA_GIT_SHA="$VER" STRATA_GIT_DIRTY="$DIRTY"
COMMON=(--system strata --endpoints "$EP" --system-version "$VER" --fsync-setting "always (group_commit=on)" --settings "$CFG" --instance-type "$ITYPE" --region "$REG" --disk "$DISK" --warmup-s "$W" --measure-s "$M")
for c in 1 16 64; do
  strata-bench "${COMMON[@]}" --workload kv-write --clients "$c" --value-bytes 256 --out "/data/results/strata-kv-write-c${c}.json" || echo "WARN: strata kv-write c${c} failed"
done
for c in 16 64; do
  strata-bench "${COMMON[@]}" --workload kv-read --clients "$c" --value-bytes 256 --out "/data/results/strata-kv-read-c${c}.json" || echo "WARN: strata kv-read c${c} failed"
done
for c in 1 16; do
  strata-bench "${COMMON[@]}" --workload log-produce --topic "prod-c${c}" --partitions 3 --clients "$c" --value-bytes 1024 --out "/data/results/strata-log-produce-c${c}.json" || echo "WARN: strata log-produce c${c} failed"
done
REMOTE
fi

if need_file strata-log-produce-c64.json; then
  reset_strata
  run_ssh_script "$C_PUB" "$STRATA_ENDPOINTS" "$GIT_SHA" "$GIT_DIRTY" "$STRATA_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; DIRTY="$3"; CFG="$4"; ITYPE="$5"; REG="$6"; DISK="$7"; W="$8"; M="$9"
export STRATA_GIT_SHA="$VER" STRATA_GIT_DIRTY="$DIRTY"
strata-bench --system strata --endpoints "$EP" --system-version "$VER" \
  --fsync-setting "always (group_commit=on)" --settings "$CFG" \
  --instance-type "$ITYPE" --region "$REG" --disk "$DISK" \
  --warmup-s "$W" --measure-s "$M" \
  --workload log-produce --topic "prod-c64" --partitions 3 --clients 64 --value-bytes 1024 \
  --out "/data/results/strata-log-produce-c64.json" || echo "WARN: strata log-produce c64 failed"
REMOTE
fi

if need_file strata-log-consume.json; then
  reset_strata
  run_ssh_script "$C_PUB" "$STRATA_ENDPOINTS" "$GIT_SHA" "$GIT_DIRTY" "$STRATA_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" "$CONSUME_RATE" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; DIRTY="$3"; CFG="$4"; ITYPE="$5"; REG="$6"; DISK="$7"; W="$8"; M="$9"; RATE="${10}"
export STRATA_GIT_SHA="$VER" STRATA_GIT_DIRTY="$DIRTY"
strata-bench --system strata --endpoints "$EP" --system-version "$VER" \
  --fsync-setting "always (group_commit=on)" --settings "$CFG" \
  --instance-type "$ITYPE" --region "$REG" --disk "$DISK" \
  --warmup-s "$W" --measure-s "$M" \
  --workload log-consume --topic "cons" --partitions 3 --rate "$RATE" --value-bytes 1024 \
  --out "/data/results/strata-log-consume.json" || echo "WARN: strata log-consume failed"
REMOTE
fi

if need_file strata-recovery.json; then
  reset_strata
  run_ssh_script "$C_PUB" "$STRATA_ENDPOINTS" "$GIT_SHA" "$GIT_DIRTY" "$STRATA_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" "$RECOVERY_KILLS" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; DIRTY="$3"; CFG="$4"; ITYPE="$5"; REG="$6"; DISK="$7"; W="$8"; M="$9"; KILLS="${10}"
export STRATA_GIT_SHA="$VER" STRATA_GIT_DIRTY="$DIRTY"
strata-bench --system strata --endpoints "$EP" --system-version "$VER" \
  --fsync-setting "always (group_commit=on)" --settings "$CFG" \
  --instance-type "$ITYPE" --region "$REG" --disk "$DISK" \
  --warmup-s "$W" --measure-s "$M" \
  --workload recovery --clients 16 --value-bytes 256 --kills "$KILLS" \
  --kill-cmd "/tmp/m7-kill.sh strata {endpoint}" \
  --restart-cmd "/tmp/m7-restart.sh strata {endpoint}" \
  --out "/data/results/strata-recovery.json" || echo "WARN: strata recovery failed"
REMOTE
fi

for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
  stop_service_pid "$h" strata
  run_ssh "$h" "rm -rf /data/strata"
done
mkdir -p "${ROOT}/results/m7"
scp "${SSH_OPTS[@]}" "ubuntu@${C_PUB}:/data/results/strata-*.json" "${ROOT}/results/m7/" 2>/dev/null || true

echo "=== Phase 2/3: etcd ${ETCD_VERSION} ==="
setup_etcd_node "$S1_PUB" 1 "$S1_PRIV"
setup_etcd_node "$S2_PUB" 2 "$S2_PRIV"
setup_etcd_node "$S3_PUB" 3 "$S3_PRIV"

ETCD_SETTINGS='{"fsync":"default (per-commit)","reads":"linearizable (serializable=false)","nodes":3}'
if need_file etcd-kv-write-c1.json || need_file etcd-kv-write-c16.json || need_file etcd-kv-write-c64.json || need_file etcd-kv-read-c16.json || need_file etcd-kv-read-c64.json; then
  reset_etcd
  run_ssh_script "$C_PUB" "$ETCD_ENDPOINTS" "$ETCD_VERSION" "$GIT_SHA" "$GIT_DIRTY" "$ETCD_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" "$RECOVERY_KILLS" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; SHA="$3"; DIRTY="$4"; CFG="$5"; ITYPE="$6"; REG="$7"; DISK="$8"; W="$9"; M="${10}"; KILLS="${11}"
export STRATA_GIT_SHA="$SHA" STRATA_GIT_DIRTY="$DIRTY"
COMMON=(--system etcd --endpoints "$EP" --system-version "$VER" --fsync-setting "default (per-commit)" --settings "$CFG" --instance-type "$ITYPE" --region "$REG" --disk "$DISK" --warmup-s "$W" --measure-s "$M")
for c in 1 16 64; do
  strata-bench "${COMMON[@]}" --workload kv-write --clients "$c" --value-bytes 256 --out "/data/results/etcd-kv-write-c${c}.json" || echo "WARN: etcd kv-write c${c} failed"
done
for c in 16 64; do
  strata-bench "${COMMON[@]}" --workload kv-read --clients "$c" --value-bytes 256 --out "/data/results/etcd-kv-read-c${c}.json" || echo "WARN: etcd kv-read c${c} failed"
done
REMOTE
fi

if need_file etcd-recovery.json; then
  reset_etcd
  run_ssh_script "$C_PUB" "$ETCD_ENDPOINTS" "$ETCD_VERSION" "$GIT_SHA" "$GIT_DIRTY" "$ETCD_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" "$RECOVERY_KILLS" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; SHA="$3"; DIRTY="$4"; CFG="$5"; ITYPE="$6"; REG="$7"; DISK="$8"; W="$9"; M="${10}"; KILLS="${11}"
export STRATA_GIT_SHA="$SHA" STRATA_GIT_DIRTY="$DIRTY"
strata-bench --system etcd --endpoints "$EP" --system-version "$VER" \
  --fsync-setting "default (per-commit)" --settings "$CFG" \
  --instance-type "$ITYPE" --region "$REG" --disk "$DISK" \
  --warmup-s "$W" --measure-s "$M" \
  --workload recovery --clients 16 --value-bytes 256 --kills "$KILLS" \
  --kill-cmd "/tmp/m7-kill.sh etcd {endpoint}" \
  --restart-cmd "/tmp/m7-restart.sh etcd {endpoint}" \
  --out "/data/results/etcd-recovery.json" || echo "WARN: etcd recovery failed"
REMOTE
fi

for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
  stop_service_pid "$h" etcd
  run_ssh "$h" "rm -rf /data/etcd"
done
scp "${SSH_OPTS[@]}" "ubuntu@${C_PUB}:/data/results/etcd-*.json" "${ROOT}/results/m7/" 2>/dev/null || true

echo "=== Phase 3/3: Redpanda ${REDPANDA_VERSION} ==="
start_redpanda_node() {
  local host="$1" id="$2" priv="$3"
  run_ssh_script "$host" "$id" "$priv" "$S1_PRIV" "$S2_PRIV" "$S3_PRIV" <<'REMOTE'
set -euo pipefail
ID="$1"; PRIV="$2"; S1="$3"; S2="$4"; S3="$5"
sudo rm -rf /data/redpanda
sudo mkdir -p /data/redpanda
sudo chown -R redpanda:redpanda /data/redpanda
sudo rpk redpanda config bootstrap --self "${PRIV}" --ips "${S1},${S2},${S3}"
sudo rpk redpanda config set redpanda.data_directory /data/redpanda
sudo rpk redpanda config set redpanda.developer_mode false || true
sudo rpk iotune --duration 10s --out /etc/redpanda/io-config.yaml || true
IO_FLAG=""
if [ -f /etc/redpanda/io-config.yaml ]; then
  sudo chmod 644 /etc/redpanda/io-config.yaml
  IO_FLAG="--io-properties-file=/etc/redpanda/io-config.yaml"
fi
RP_BIN=$(command -v redpanda || echo /opt/redpanda/libexec/redpanda)
sudo -u redpanda bash -c "nohup ${RP_BIN} --redpanda-cfg /etc/redpanda/redpanda.yaml ${IO_FLAG} --smp 4 --memory 24G --default-log-level=info >/tmp/redpanda.log 2>&1 </dev/null & echo \$! > /tmp/redpanda.pid"
REMOTE
}

start_redpanda_node "$S1_PUB" 1 "$S1_PRIV"
start_redpanda_node "$S2_PUB" 2 "$S2_PRIV"
start_redpanda_node "$S3_PUB" 3 "$S3_PRIV"

RP_HEALTHY=0
for _ in $(seq 1 60); do
  if run_ssh "$S1_PUB" "rpk -X admin.hosts=${S1_PRIV}:9644 cluster health 2>/dev/null | grep -qi 'Healthy.*true'"; then
    RP_HEALTHY=1
    break
  fi
  sleep 2
done
if [ "$RP_HEALTHY" -ne 1 ]; then
  echo "error: Redpanda cluster did not become healthy" >&2
  run_ssh "$S1_PUB" "tail -n 50 /tmp/redpanda.log" || true
  exit 1
fi
run_ssh "$S1_PUB" "rpk -X admin.hosts=${S1_PRIV}:9644 cluster config set write_caching_default false && rpk -X admin.hosts=${S1_PRIV}:9644 cluster config set default_topic_replications 3 && rpk -X admin.hosts=${S1_PRIV}:9644 cluster config get write_caching_default"

RP_SETTINGS='{"acks":"all (-1)","write_caching_default":false,"replication_factor":3,"partitions":3,"compression":"none","nodes":3}'
run_ssh_script "$C_PUB" "$RP_ENDPOINTS" "$REDPANDA_VERSION" "$GIT_SHA" "$GIT_DIRTY" "$RP_SETTINGS" "$INSTANCE_TYPE" "$AWS_REGION" "$DISK_DESC" "$WARMUP_S" "$MEASURE_S" "$CONSUME_RATE" <<'REMOTE'
set -euo pipefail
EP="$1"; VER="$2"; SHA="$3"; DIRTY="$4"; CFG="$5"; ITYPE="$6"; REG="$7"; DISK="$8"; W="$9"; M="${10}"; RATE="${11}"
export STRATA_GIT_SHA="$SHA" STRATA_GIT_DIRTY="$DIRTY"
COMMON=(--system redpanda --endpoints "$EP" --system-version "$VER" --fsync-setting "write_caching_default=false, acks=all" --settings "$CFG" --instance-type "$ITYPE" --region "$REG" --disk "$DISK" --warmup-s "$W" --measure-s "$M")
for c in 1 16 64; do
  strata-bench "${COMMON[@]}" --workload log-produce --topic "prod-c${c}" --partitions 3 --clients "$c" --value-bytes 1024 --out "/data/results/redpanda-log-produce-c${c}.json" || echo "WARN: redpanda log-produce c${c} failed"
done
strata-bench "${COMMON[@]}" --workload log-consume --topic "cons" --partitions 3 --rate "$RATE" --value-bytes 1024 --out "/data/results/redpanda-log-consume.json" || echo "WARN: redpanda log-consume failed"
REMOTE

for h in "$S1_PUB" "$S2_PUB" "$S3_PUB"; do
  stop_service_pid "$h" redpanda
  run_ssh "$h" "sudo rm -rf /data/redpanda"
done

mkdir -p "${ROOT}/results/m7"
scp "${SSH_OPTS[@]}" "ubuntu@${C_PUB}:/data/results/*.json" "${ROOT}/results/m7/" || true
echo "Copied cloud benchmark JSONs to ${ROOT}/results/m7/"
