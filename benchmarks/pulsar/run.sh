#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$DIR/../.." && pwd)"
COMPOSE="$DIR/compose/compose.yaml"
BIN="${BENCH_BIN:-$DIR/bin/pulsar-bench}"
RESULTS="${RESULTS_DIR:-$DIR/results}"

ADMIN="${ADMIN:-http://localhost:8080}"
SERVICE="${SERVICE:-pulsar://localhost:6650}"
TENANT="${TENANT:-public}"
NAMESPACE="${NAMESPACE:-default}"
PREFIX="${PREFIX:-bench}"
TOTAL="${TOTAL:-5000000}"
CLUSTER="${CLUSTER:-cluster-a}"
CONCURRENCY="${CONCURRENCY:-256}"
METRICS_PORT="${METRICS_PORT:-9100}"

usage() {
  cat <<'EOF'
Usage: ./run.sh <command> [args]

Commands:
  up                       Start Pulsar 5.0.1 + Oxia, create tenant/namespace, build the tool
  down                     Stop the cluster and delete its volumes
  create                   Create TOTAL topics
  ramp                     Create topics in stages (STAGES, default 10k..5M)
  traffic [duration]       Produce and consume concurrently (default 2m)
  connections [duration]   Hold CLIENT_INSTANCES client instances open (default 5m)
  chaos [duration]         Run produce, restart the broker, measure recovery
  churn [duration]         Create producer -> send -> close on random topics
  subscribe                Create a cursor on every topic in range
  verify                   Sample topics and check they exist
  cleanup                  Delete all topics in range
  build                    Build the benchmark binary
  image                    Build the static binary and the pulsar-bench container image

Environment:
  TOTAL=5000000            Topic count (exclusive upper bound)
  STAGES="10000 100000 ..." Ramp stages
  HANDLES=1000             Producer/consumer handles
  CLIENT_INSTANCES=10      Independent Pulsar clients (connection pools)
  RATE=0                   Target operations/s; 0 = unlimited
  DURATION=0               Traffic duration; 0 = until signal
  METRICS_PORT=9100        First Prometheus port (workers use +1, +2, ...)
  RESULTS_DIR=...          JSON report directory
  PREFIX=bench             Topic name prefix
  ADMIN/SERVICE/TENANT/NAMESPACE/CLUSTER   Pulsar endpoints and names
  TOKEN_FILE=...           Pulsar JWT token file (admin + client)
  TLS_CA=...               CA certificate for pulsar+ssl:// and https:// admin
  TLS_INSECURE=true        Skip TLS verification (testing only)
  LISTENER_NAME=external   Listener name for lookup (clusters with an external listener)

Examples:
  ./run.sh up
  ./run.sh create
  HANDLES=10000 CLIENT_INSTANCES=100 ./run.sh traffic 5m
  CLIENT_INSTANCES=1000 ./run.sh connections 5m
  ./run.sh chaos 5m
EOF
}

build() {
  mkdir -p "$(dirname "$BIN")" "$RESULTS"
  (cd "$ROOT" && go build -o "$BIN" ./benchmarks/pulsar)
}

image() {
  mkdir -p "$(dirname "$BIN")"
  (cd "$ROOT" && CGO_ENABLED=0 go build -o "$BIN" ./benchmarks/pulsar)
  docker build -f "$DIR/Dockerfile" -t "${IMAGE:-pulsar-bench:dev}" "$DIR"
}

bench() {
  local extra=()
  [[ -n "${TOKEN_FILE:-}" ]] && extra+=(-token-file "$TOKEN_FILE")
  [[ -n "${TLS_CA:-}" ]] && extra+=(-tls-ca "$TLS_CA")
  [[ "${TLS_INSECURE:-false}" == "true" ]] && extra+=(-tls-insecure)
  [[ -n "${LISTENER_NAME:-}" ]] && extra+=(-listener-name "$LISTENER_NAME")
  "$BIN" \
    -admin "$ADMIN" \
    -service "$SERVICE" \
    -tenant "$TENANT" \
    -namespace "$NAMESPACE" \
    -prefix "$PREFIX" \
    -cluster "$CLUSTER" \
    -total "$TOTAL" \
    ${extra[@]+"${extra[@]}"} \
    "$@"
}

compose() {
  docker compose -f "$COMPOSE" "$@"
}

wait_pulsar() {
  printf 'waiting for Pulsar at %s ' "$ADMIN"
  for _ in $(seq 1 180); do
    if curl -fsS "$ADMIN/admin/v2/brokers/health" >/dev/null 2>&1; then
      printf 'ok\n'
      return 0
    fi
    printf '.'
    sleep 2
  done
  printf 'timed out\n' >&2
  return 1
}

up() {
  compose up -d
  wait_pulsar
  build
  bench -mode setup
}

down() {
  compose down -v
}

create() {
  build
  bench -mode setup
  bench -mode create -concurrency "$CONCURRENCY" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/create-$(date +%Y%m%d-%H%M%S).json"
}

ramp() {
  build
  bench -mode setup
  local previous=0
  for target in ${STAGES:-10000 100000 500000 1000000 2000000 5000000}; do
    echo "=== create stage: $target topics ==="
    bench -mode create -start "$previous" -end "$target" \
      -concurrency "$CONCURRENCY" -metrics-port "$METRICS_PORT" \
      -report "$RESULTS/create-$target-$(date +%Y%m%d-%H%M%S).json"
    previous="$target"
    if [[ "${TRAFFIC_AT_STAGE:-false}" == "true" ]]; then
      traffic "${STAGE_DURATION:-60s}"
    fi
  done
}

traffic() {
  local duration="${1:-${DURATION:-2m}}"
  local handles="${HANDLES:-1000}"
  local clients="${CLIENT_INSTANCES:-10}"
  local rate="${RATE:-0}"
  build
  echo "=== traffic: $handles handles, $clients clients, rate=$rate/s, duration=$duration ==="
  bench -mode produce -duration "$duration" -handles "$handles" -client-instances "$clients" \
    -rate "$rate" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/produce-$(date +%Y%m%d-%H%M%S).json" &
  local producer=$!
  bench -mode consume -duration "$duration" -handles "$handles" -client-instances "$clients" \
    -metrics-port "$((METRICS_PORT + 1))" -subscription "$PREFIX-traffic" \
    -report "$RESULTS/consume-$(date +%Y%m%d-%H%M%S).json" &
  local consumer=$!
  wait "$producer" "$consumer"
}

connections() {
  local duration="${1:-${DURATION:-5m}}"
  local clients="${CLIENT_INSTANCES:-100}"
  build
  echo "=== holding $clients client instances for $duration ==="
  bench -mode connections -duration "$duration" -client-instances "$clients" -handles "$clients" \
    -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/connections-$(date +%Y%m%d-%H%M%S).json"
}

chaos() {
  local duration="${1:-${DURATION:-5m}}"
  build
  bench -mode produce -duration "$duration" -handles "${HANDLES:-1000}" \
    -client-instances "${CLIENT_INSTANCES:-10}" -rate "${RATE:-100}" \
    -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/chaos-produce-$(date +%Y%m%d-%H%M%S).json" &
  local producer=$!
  sleep "${CHAOS_AFTER:-30s}"
  echo "=== broker connections before restart ==="
  compose exec -T broker bash -c "netstat -tn | grep ':6650' | grep -c ESTABLISHED" || true
  echo "=== restarting broker ==="
  compose restart broker
  wait_pulsar
  wait "$producer"
}

churn() {
  local duration="${1:-${DURATION:-2m}}"
  build
  bench -mode churn -duration "$duration" -concurrency "${CHURN_CONCURRENCY:-256}" \
    -rate "${CHURN_RATE:-0}" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/churn-$(date +%Y%m%d-%H%M%S).json"
}

subscribe() {
  build
  bench -mode subscribe -concurrency "$CONCURRENCY" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/subscribe-$(date +%Y%m%d-%H%M%S).json"
}

verify() {
  build
  bench -mode verify -sample "${SAMPLE:-10000}" -concurrency "$CONCURRENCY" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/verify-$(date +%Y%m%d-%H%M%S).json"
}

cleanup() {
  build
  bench -mode delete -concurrency "$CONCURRENCY" -metrics-port "$METRICS_PORT" \
    -report "$RESULTS/delete-$(date +%Y%m%d-%H%M%S).json"
}

command="${1:-}"
shift || true
case "$command" in
  up) up ;;
  down) down ;;
  create) create ;;
  ramp) ramp ;;
  traffic) traffic "$@" ;;
  connections) connections "$@" ;;
  chaos) chaos "$@" ;;
  churn) churn "$@" ;;
  subscribe) subscribe ;;
  verify) verify ;;
  cleanup) cleanup ;;
  build) build ;;
  image) image ;;
  *) usage; exit 1 ;;
esac
