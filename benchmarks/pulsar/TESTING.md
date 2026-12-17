# Pulsar 5M-topic benchmark — test runbook

Step-by-step instructions for every test in the Pulsar capacity test. Commands assume you run from a **dev pod** that has the Armada checkout, Go, and network access to the dev cluster's Pulsar.

## 0. Before you start

### Safety

- **5M topics is not isolated to a namespace.** It grows metadata in Oxia, Broker state, and BookKeeper ledgers for the whole cluster. On a shared dev cluster, coordinate first or use a dedicated cluster.
- Prefer a dedicated tenant/namespace/prefix per run, e.g. `TENANT=pulsar-bench`, `NAMESPACE=capacity`, `PREFIX=bench-2026-12`. Never reuse a production prefix.
- Check that inactive-topic deletion will not remove benchmark topics mid-run (`brokerDeleteInactiveTopicsEnabled=false`). If the dev cluster has it enabled and you cannot change it, expect topics to disappear.
- Budget time: creating 5M topics takes tens of minutes to hours; traffic/churn/chaos add more; cleanup takes a while.
- Do not test 5M concurrent consumers. The realistic shape is millions of mostly idle topics plus a small active set.
- `subscribe` creates one cursor per topic. At 5M that roughly doubles metadata; do it as its own stage.

### Confirm the target cluster

If the dev cluster does not have a Pulsar 5.0 + Oxia deployment yet, install it first with [INSTALL.md](INSTALL.md) (`helm/values-oxia-dev.yaml` for a small dev install, `helm/values-oxia.yaml` for the 5M run).

```bash
kubectl get pods -n <namespace> | grep -i -E 'oxia|broker|bookie'
```

- Pulsar **5.0.x** and **Oxia** must be running. ZooKeeper caps out around ~1M topics.
- Confirm brokers use Oxia: look for `metadataStoreUrl=oxia://...` in broker config/logs.
- Note the broker pod names and the Oxia pod names for the failure tests.

### Build in the dev pod

```bash
cd <armada checkout>
go build -o /tmp/pulsar-bench ./benchmarks/pulsar
mkdir -p benchmarks/pulsar/results
```

### Set the endpoints

Use the same endpoints the Armada components in the dev cluster use.

```bash
export ADMIN=http://pulsar-broker.<namespace>:8080
export SERVICE=pulsar://pulsar-proxy.<namespace>:6650
export TENANT=public
export NAMESPACE=default
export PREFIX=bench-5m
export CLUSTER=<dev-cluster-name>
export TOTAL=5000000
export RESULTS=$PWD/benchmarks/pulsar/results

# Only if auth/TLS is enabled:
export TOKEN_FILE=/path/to/jwt-token
export TLS_CA=/path/to/ca.crt
# export TLS_INSECURE=true       # testing only
# export LISTENER_NAME=external  # only if lookup needs a non-default listener
```

With TLS: `ADMIN=https://...`, `SERVICE=pulsar+ssl://...`. `TOKEN_FILE` is used as the admin `Authorization: Bearer` header and by the Pulsar client; `TLS_CA` is used for both.

Find services if unsure:

```bash
kubectl get svc -n <namespace> | grep -i pulsar
```

Check connectivity:

```bash
curl -fsS "$ADMIN/admin/v2/brokers/health" && echo
```

### Handy helper for multi-process runs

`run.sh` handles single-process tests. For sharded multi-process runs from the pod, define:

```bash
bench() {
  local extra=()
  [[ -n "${TOKEN_FILE:-}" ]] && extra+=(-token-file "$TOKEN_FILE")
  [[ -n "${TLS_CA:-}" ]] && extra+=(-tls-ca "$TLS_CA")
  [[ "${TLS_INSECURE:-false}" == "true" ]] && extra+=(-tls-insecure)
  [[ -n "${LISTENER_NAME:-}" ]] && extra+=(-listener-name "$LISTENER_NAME")
  /tmp/pulsar-bench \
    -admin "$ADMIN" -service "$SERVICE" \
    -tenant "$TENANT" -namespace "$NAMESPACE" -prefix "$PREFIX" \
    -cluster "$CLUSTER" -total "$TOTAL" \
    ${extra[@]+"${extra[@]}"} "$@"
}
```

Every test below has a **What to record** and **Pass** section. Fill in the targets (p99, error rate, recovery time) before the run.

## Test summary

| ID | Test | Goal | Scale |
|---|---|---|---|
| T0 | Pre-flight | Endpoints, auth, hygiene | 1 request |
| T1 | Smoke | Tool and metrics work end-to-end | 10k topics |
| T2 | Ramp | Catalog growth and metadata pressure | 10k → 5M topics |
| T3 | Churn | On-demand lookup/topic-load latency | 5M catalog, steady rate |
| T4 | Steady-state traffic | 10k handles produce/consume | 5M catalog |
| T5 | Connections | 10k TCP connections and reconnect | 5M catalog |
| T6 | Cursor scale | One subscription/cursor per topic | 100k → 5M |
| T7 | Failure | Broker and Oxia failure recovery | 5M catalog + traffic |
| T8 | Cleanup | Delete rate and metadata reclamation | 5M topics |
| T9 | Rate sweep (optional) | Latency knee at increasing rates | 5M catalog |

---

## T0 — Pre-flight

**Goal:** confirm the dev pod can reach the dev cluster and that no old benchmark topics exist.

1. Build and set the endpoints as in section 0.
2. Check health:

   ```bash
   curl -fsS "$ADMIN/admin/v2/brokers/health" && echo
   ```

3. List existing benchmark topics in the target prefix (best effort):

   ```bash
   curl -s "$ADMIN/admin/v2/persistent/$TENANT/$NAMESPACE" | grep -o "\"$PREFIX-[0-9]*\"" | head
   ```

   If stale topics exist from an earlier run, delete them with T8 before starting (or use a new `PREFIX`).

**Pass:** health returns `ok`; no unexpected topics in the prefix.

---

## T1 — Smoke test (10k topics)

**Goal:** verify the whole tool, metrics, and cleanup on a small catalog before the 5M run. Do not skip this.

```bash
export TOTAL=10000

# Create
./benchmarks/pulsar/run.sh create

# Verify all sampled topics exist
TOTAL=10000 SAMPLE=10000 ./benchmarks/pulsar/run.sh verify

# Produce + consume
TOTAL=10000 HANDLES=100 CLIENT_INSTANCES=10 ./benchmarks/pulsar/run.sh traffic 2m

# Cold-topic churn
TOTAL=10000 CHURN_CONCURRENCY=32 CHURN_RATE=100 ./benchmarks/pulsar/run.sh churn 1m

# Create one cursor per topic
TOTAL=10000 CONCURRENCY=64 ./benchmarks/pulsar/run.sh subscribe

# Delete and verify
TOTAL=10000 ./benchmarks/pulsar/run.sh cleanup
TOTAL=10000 SAMPLE=10000 ./benchmarks/pulsar/run.sh verify
```

**What to record:** `benchmarks/pulsar/results/*.json`.

**Pass:**
- `create`: `topics_created_total = 10000`, `topic_create_errors_total = 0`.
- `verify` after create: `topics_existing_total = 10000`, `topics_missing_total = 0`.
- `traffic`: produced ≈ consumed (or consumed tracks produced), no sustained produce/ack errors.
- `churn`: `churn_total > 0`, `churn_errors_total = 0`.
- `subscribe`: `subscriptions_created_total = 10000`, `subscription_errors_total = 0`.
- `cleanup`: `topics_deleted_total = 10000`, `topic_delete_errors_total = 0`; `verify` then reports all sampled topics missing.

---

## T2 — Catalog ramp to 5M topics

**Goal:** measure topic creation throughput/latency and cluster health as the catalog grows.

```bash
export TOTAL=5000000
export PREFIX=bench-5m

STAGES="10000 100000 500000 1000000 2000000 5000000" \
  ./benchmarks/pulsar/run.sh ramp
```

`ramp` creates each stage's new range in sequence and writes one JSON report per stage (`results/create-<target>-*.json`). Scrape metrics continuously while it runs (see "Metrics" below). For a controlled stage test, run one stage at a time by setting `STAGES` to the stages you want; to resume from an existing stage, run a new `create` over the next range with `-start`/`-end` using the `bench` helper:

```bash
# Example: create 100k..500k only
bench -mode=create -start 100000 -end 500000 -concurrency 256 -report "$RESULTS/create-500k.json"
```

After each stage:

1. Record creation rate and p99 from Prometheus (or the stage report).
2. Run a sampled verify:

   ```bash
   TOTAL=5000000 SAMPLE=10000 ./benchmarks/pulsar/run.sh verify
   ```

3. Record broker `pulsar_broker_topics_count`, heap/GC/CPU, FD count; Oxia op rate/latency, shard health, disk; BookKeeper ledger count.
4. Wait for metadata to settle (watch Oxia latency and broker load) before the next stage.

**What to record:** per-stage create rate, p99, error count, broker/Oxia/BookKeeper snapshots, and storage growth.

**Pass:**
- All stages complete without broker or Oxia restart/OOM.
- `topic_create_errors_total = 0` (transient 5xx retries are fine as long as they succeed).
- No sustained `pulsar_broker_lookup_pending_requests` / `pulsar_broker_topic_load_pending_requests` growth; `pulsar_topic_load_failed_count` stays flat.
- Verify samples find topics at each stage.
- Oxia disk/CPU are within the cluster budget and trends are understood.

---

## T3 — On-demand lookup / cold-topic churn

**Goal:** measure what it costs to touch a random cold topic in the 5M catalog: lookup, load, produce, close.

Preconditions: catalog populated to the target size (at least 1M; 5M for the real test).

```bash
export TOTAL=5000000

# Steady rate
TOTAL=5000000 CHURN_CONCURRENCY=256 CHURN_RATE=100 \
  ./benchmarks/pulsar/run.sh churn 10m

# Repeat at higher rates to find the knee, e.g. 500/s and 1000/s:
TOTAL=5000000 CHURN_CONCURRENCY=256 CHURN_RATE=500 \
  ./benchmarks/pulsar/run.sh churn 10m
```

**What to record:**
- `pulsar_bench_churn_total`, `pulsar_bench_churn_errors_total`.
- `pulsar_bench_churn_latency_seconds` p50/p99/p99.9.
- Broker lookup/load pending requests, topic load failures, CPU/heap.
- Oxia metadata ops/latency.

**Pass:**
- Error rate below your target (e.g. < 0.1%).
- Churn p99 within the target at the expected steady rate.
- No broker/Oxia instability; no unbounded pending lookup/load queue.

---

## T4 — Steady-state traffic (10k handles)

**Goal:** hold a realistic active set of producers/consumers across the 5M catalog.

`run.sh traffic` starts one producer process and one consumer process. Each gets `HANDLES` handles and `CLIENT_INSTANCES` clients. So `HANDLES=5000` is 5k producers + 5k consumers = **10k handles**.

```bash
export TOTAL=5000000

# Max throughput
TOTAL=5000000 HANDLES=5000 CLIENT_INSTANCES=50 \
  ./benchmarks/pulsar/run.sh traffic 10m

# Fixed-rate latency run
TOTAL=5000000 HANDLES=5000 CLIENT_INSTANCES=50 RATE=5000 \
  ./benchmarks/pulsar/run.sh traffic 10m

# Mixed with churn on the side:
# run traffic in one terminal and T3 churn in another.
```

**What to record:**
- Produced/consumed totals and rates, produce/ack errors.
- Produce p99 and publish-to-consume p99.
- Broker connections, heap/GC/CPU, BookKeeper write/read rates.
- Backlog/cursor lag (if your broker metrics expose it).

**Pass:**
- Produce and consume stay stable for the full duration; no growing backlog or consumer lag.
- Errors stay at zero or below target; latency within target for the chosen rate.
- Broker/Oxia remain healthy.

---

## T5 — 10k TCP connections and reconnect behaviour

**Goal:** open ~10k independent client connection pools and verify the broker survives, then force reconnects.

`connections` opens `CLIENT_INSTANCES` clients and holds them (one producer per client), sending a keepalive every `-connection-interval` (30s default).

Single process (heavy; watch pod `ulimit -n` and memory):

```bash
TOTAL=5000000 CLIENT_INSTANCES=10000 \
  ./benchmarks/pulsar/run.sh connections 10m
```

Sharded across 10 processes from the dev pod (1000 clients each = 10k connections):

```bash
for i in $(seq 0 9); do
  bench -mode=connections \
    -worker-index "$i" -workers-total 10 \
    -client-instances 1000 -handles 1000 -duration 10m \
    -metrics-port $((9100 + i)) \
    -report "$RESULTS/connections-$i.json" &
done
wait
```

Confirm connections on the broker side (use the broker pod / node tooling available in your cluster), and record `pulsar_bench_client_instances` and `pulsar_bench_active_handles` per worker.

**What to record:** connection count, broker/container FDs and memory, keepalive produce errors, latency during hold.

**Pass:**
- 10k connections establish and hold without broker OOM/FD exhaustion or client errors.
- Broker CPU/memory/connection count stabilise (no runaway reconnect loop).

## T6 — Cursor scale (one subscription per topic)

**Goal:** measure metadata cost of one cursor per topic, which is the realistic Armada shape for active jobsets.

Run this as a separate stage, after T2. Start small:

```bash
# 100k cursors first
TOTAL=100000 CONCURRENCY=64 ./benchmarks/pulsar/run.sh subscribe
TOTAL=100000 SAMPLE=10000 ./benchmarks/pulsar/run.sh verify

# then a larger range if healthy
TOTAL=1000000 CONCURRENCY=64 ./benchmarks/pulsar/run.sh subscribe
```

To run a specific range without deleting earlier topics, use the helper:

```bash
bench -mode=subscribe -start 0 -end 100000 -concurrency 64 -report "$RESULTS/subscribe-100k.json"
```

**What to record:** subscribe rate/latency, `subscriptions_created_total`, errors, Oxia disk/ops growth, broker subscription count (`pulsar_broker_subscriptions_count`), and the cost delta vs T2.

**Pass:** subscriptions created without errors; Oxia/broker stay healthy; storage growth is understood and within budget. Full 5M cursors is only a pass if the measured Oxia/BookKeeper cost fits the target cluster.

---

## T7 — Broker and Oxia failure recovery

**Goal:** reproduce the "Pulsar goes down and connections kill it" scenario under load.

1. Start a load test in one terminal (T4 traffic or T5 connections), e.g.:

   ```bash
   TOTAL=5000000 HANDLES=5000 CLIENT_INSTANCES=50 RATE=1000 \
     ./benchmarks/pulsar/run.sh traffic 15m
   ```

2. While it runs, find the broker pod and delete it:

   ```bash
   kubectl get pods -n <namespace> | grep -i broker
   kubectl delete pod <broker-pod> -n <namespace>
   # or rolling restart all brokers:
   kubectl rollout restart statefulset/<broker-statefulset> -n <namespace>
   ```

3. Watch recovery:
   - client: produce/consume errors, `pulsar_bench_active_handles`, `pulsar_bench_client_instances`, latency;
   - broker: pod restart time, connections/FDs, heap, logs;
   - cluster: `pulsar_broker_topics_count`, lookup/load queues, `pulsar_topic_load_failed_count`.
4. Record time from pod deletion to first successful produce/consume and to stable connections.
5. Repeat the test by deleting an **Oxia** pod:

   ```bash
   kubectl get pods -n <namespace> | grep -i oxia
   kubectl delete pod <oxia-pod> -n <namespace>
   ```

6. Repeat with a larger connection count if the first run stays healthy.

**What to record:** error counts and rates, peak connections, peak FDs/memory, recovery time, broker/Oxia logs. Look specifically for a connection storm: broker connection count or FD usage spiking far above baseline when it comes back.

**Pass:**
- Broker survives (no OOM, no crash loop, no FD exhaustion).
- Produce/consume errors are transient and stop; connections return to baseline within your recovery target.
- Topic catalog survives: `verify` sample and topic count unchanged after recovery.
- Oxia failure does not lose metadata or wedge brokers.

---

## T8 — Cleanup and metadata reclamation

**Goal:** measure delete throughput and confirm the cluster returns to baseline.

```bash
export TOTAL=5000000
./benchmarks/pulsar/run.sh cleanup
./benchmarks/pulsar/run.sh verify
```

`cleanup` deletes every topic in `[0, TOTAL)` with `?force=true` (this also deletes subscriptions/cursors on those topics).

**What to record:**
- `topics_deleted_total`, `topic_delete_errors_total`, delete rate/p99.
- `pulsar_broker_topics_count` returning to the pre-test baseline.
- Oxia disk/keys and BookKeeper ledger count trending down.
- A verify sample reporting missing topics.

**Pass:** all topics deleted without errors; broker/Oxia state returns to baseline (allow time for compaction/GC); no leftover cursors.

---

## T9 — Rate sweep (optional)

**Goal:** find the throughput knee for traffic and churn before choosing production limits.

Run `traffic` and `churn` at increasing rates for a fixed duration, e.g. `RATE=1000, 5000, 10000, 50000` (traffic) and `CHURN_RATE=100, 500, 1000` (churn). For each point record p50/p99 latency, error rate, CPU, Oxia ops, and look for the rate where p99 or errors start climbing.

---

## Metrics and collection

### Artifacts

- JSON reports from `run.sh` and the `bench` helper: `benchmarks/pulsar/results/*.json`.
- Worker metrics endpoint: `:9100/metrics` per process (ports 9100, 9101, ... for multi-process).
- Prometheus scrape config for worker/broker/Oxia: `benchmarks/pulsar/prometheus/prometheus.yml`. If the dev cluster's Prometheus scrapes pods, add a scrape/PodMonitor for the dev pod on the metrics ports; otherwise `curl` each endpoint during stages.

### Useful PromQL

```promql
# creation rate and p99
sum(rate(pulsar_bench_topics_created_total[1m]))
histogram_quantile(0.99, sum(rate(pulsar_bench_topic_create_latency_seconds_bucket[1m])) by (le))

# catalog and lookup/load pressure
sum(pulsar_broker_topics_count)
sum(pulsar_broker_lookup_pending_requests)
sum(pulsar_broker_topic_load_pending_requests)
sum(rate(pulsar_topic_load_failed_count[5m]))

# traffic and churn
sum(rate(pulsar_bench_messages_produced_total[1m]))
sum(rate(pulsar_bench_messages_consumed_total[1m]))
sum(rate(pulsar_bench_churn_total[1m]))
sum(rate(pulsar_bench_churn_latency_seconds_sum[1m]))
  / sum(rate(pulsar_bench_churn_latency_seconds_count[1m]))

# connections
sum(pulsar_bench_client_instances)
sum(pulsar_bench_active_handles)
```

Also capture: broker heap/GC/CPU/FDs, BookKeeper ledger count and write/read rates, Oxia op rate/latency/shard health/disk.

## Results log template

Keep one row per test/stage (commit the filled file outside the benchmark results directory if useful):

| Test | Date | Cluster/namespace | Prefix | Config (key env) | Result | Report(s) |
|---|---|---|---|---|---|---|
| T1 Smoke | | | | TOTAL=10k | | |
| T2 Ramp 100k | | | | STAGES=... | | |
| T2 Ramp 5M | | | | | | |
| T3 Churn | | | | rate=... | | |
| T4 Traffic | | | | handles=..., rate=... | | |
| T5 Connections | | | | clients=... | | |
| T6 Subscribe | | | | range=... | | |
| T7 Broker fail | | | | while T4/T5 | | |
| T7 Oxia fail | | | | while T4/T5 | | |
| T8 Cleanup | | | | | | |

## Final checklist

- [ ] T0 health and clean prefix.
- [ ] T1 smoke passed and cleaned up.
- [ ] T2 staged to 5M, metrics captured per stage.
- [ ] T3 churn at target rate, error rate and p99 recorded.
- [ ] T4 10k-handle traffic run, backlog stable.
- [ ] T5 10k connections held; broker stable.
- [ ] T6 cursor scale measured separately.
- [ ] T7 broker and Oxia failures recovered; no connection storm.
- [ ] T8 cleanup verified; cluster back to baseline.
- [ ] All JSON reports and Prometheus snapshots collected.
