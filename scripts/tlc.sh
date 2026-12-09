#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VERSION="v1.8.0"
SHA256="28db9aefb82351b746c3d87cfab58a9c82ae704ebcc9ee7544b79e68462d6f1b"
JAR="${TLA2TOOLS_JAR:-${ROOT}/target/tla2tools-${VERSION}.jar}"
URL="https://github.com/tlaplus/tlaplus/releases/download/${VERSION}/tla2tools.jar"

verify_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    echo "${SHA256}  ${1}" | sha256sum -c -
  else
    echo "${SHA256}  ${1}" | shasum -a 256 -c -
  fi
}

mkdir -p "$(dirname "$JAR")"
if [ ! -f "$JAR" ] || ! verify_sha256 "$JAR" >/dev/null 2>&1; then
  curl -fsSL "$URL" -o "$JAR"
  verify_sha256 "$JAR"
fi

JAVA_BIN="${JAVA_BIN:-}"
if [ -z "$JAVA_BIN" ] && [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
  JAVA_BIN="${JAVA_HOME}/bin/java"
elif [ -z "$JAVA_BIN" ] && java -version >/dev/null 2>&1; then
  JAVA_BIN="java"
fi

if [ -n "$JAVA_BIN" ]; then
  METADIR=$(mktemp -d "${TMPDIR:-/tmp}/tlc-states.XXXXXX")
  trap 'rm -rf "$METADIR"' EXIT
  "$JAVA_BIN" -Xmx2g -XX:+UseParallelGC -cp "$JAR" tlc2.TLC \
    -deadlock -workers auto -metadir "$METADIR" \
    -config "${ROOT}/spec/StrataRaft.cfg" "${ROOT}/spec/StrataRaft.tla" "$@"
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  exec docker run --rm \
    -v "${ROOT}:/work" \
    -w /work \
    eclipse-temurin:21-jre-alpine \
    java -Xmx2g -XX:+UseParallelGC -cp "/work/${JAR#${ROOT}/}" tlc2.TLC \
      -deadlock -workers auto -metadir /tmp/tlc-states \
      -config /work/spec/StrataRaft.cfg /work/spec/StrataRaft.tla "$@"
else
  echo "java (or JAVA_HOME/JAVA_BIN) or running docker is required to run TLC" >&2
  exit 1
fi
