# Pulsar topic-scale benchmark

Answers one question: **can Pulsar hold millions of independent `(queue, jobset)`-style topics, and at what cost?**

Redis streams are cheap keys; a Pulsar topic is a managed ledger plus metadata plus broker state. So this measures the workload, not per-topic parity:

- bulk-create a large catalog of non-partitioned topics,
- sample them for on-demand lookup/load/subscribe latency,
- hold thousands of producer/consumer handles,
- churn cold topics,
- restart the broker and measure recovery,
- clean up and verify metadata is reclaimed.

## Versions

- Pulsar **5.0.1** (latest LTS).
- **Oxia** metadata store. ZooKeeper is documented around ~1M topics; Oxia is what makes 5M feasible.
- Go client `pulsar-client-go` v0.21.0 (same version Armada uses).

## Layout

```
benchmarks/pulsar/
  main.go                  binary: flags, dispatch, signals
  admin.go                 admin REST: setup, create, delete, verify
  traffic.go               produce, consume, subscribe, churn, connections
  metrics.go               Prometheus metrics + JSON report
  compose/compose.yaml     single-node Pulsar 5.0.1 + Oxia (smoke)
  helm/values-oxia.yaml    starting point for the 5M-topic cluster
  prometheus/prometheus.yml scrape config for workers + Pulsar + Oxia
  run.sh                   staged orchestration
  results/                 JSON reports (created at runtime)
```

## Quick start (single node)

```bash
./benchmarks/pulsar/run.sh up                    # Pulsar 5.0.1 + Oxia, tenant/namespace
TOTAL=10000 ./benchmarks/pulsar/run.sh create     # small smoke run
TOTAL=10000 ./benchmarks/pulsar/run.sh verify
TOTAL=10000 HANDLES=100 ./benchmarks/pulsar/run.sh traffic 2m
TOTAL=10000 ./benchmarks/pulsar/run.sh churn 1m
TOTAL=10000 ./benchmarks/pulsar/run.sh cleanup
./benchmarks/pulsar/run.sh down
```

Start with a small `TOTAL` (10k–100k) on the compose stack. Do not point the compose stack at 5M; use the Helm cluster. The compose broker advertises `127.0.0.1`, so it is intended for host-run clients.

## Modes

| Mode | What it measures |
|---|---|
| `setup` | Creates tenant/namespace via admin REST (idempotent). |
| `create` | Parallel `PUT` per topic. 204 created, 409 already exists, 5xx retried. |
| `delete` | Parallel `DELETE ?force=true`. |
| `verify` | Samples `-sample` topics and checks they exist. |
| `produce` | Opens `-handles` producers, sends at `-rate` (0 = max). |
| `consume` | Opens `-handles` consumers, acks, records publish-to-consume latency. |
| `subscribe` | Creates a persistent cursor on every topic in range, then closes. |
| `churn` | Random topic: create producer → send → close. Measures lookup/load on cold topics. |
| `connections` | Opens `-client-instances` clients (one producer each) and holds them; sends a keepalive every `-connection-interval` (default 30s) so idle connections are not released. |

Every mode exposes Prometheus metrics on `-metrics-port` (`/metrics`) and writes a JSON report with `-report`.

## Connections vs handles

The Pulsar Go client multiplexes producers/consumers over `MaxConnectionsPerBroker` TCP connections (default 1) per client instance. They are not the same number:

- `-handles` = producers/consumers. 10k handles with 10 clients is cheap.
- `-client-instances` = independent connection pools ≈ TCP connections. 10k TCP connections needs ~10k client instances (or many worker processes).

For the reconnect-storm test, use `connections` or `produce` with many `-client-instances`, then restart the broker (`run.sh chaos`).

## Staged ramp

```bash
STAGES="10000 100000 500000 1000000 2000000 5000000" ./benchmarks/pulsar/run.sh ramp
```

Measure after each stage:

- create rate and `pulsar_bench_topic_create_latency_seconds` p99,
- Pulsar: `pulsar_broker_topics_count`, `pulsar_broker_lookup*`, `pulsar_broker_topic_load_pending_requests`, `topic_load_failed_total`,
- Oxia: op rate/latency, shard health, disk,
- broker heap/GC/CPU, BookKeeper ledger count.

Then run `traffic` and `churn` at the target size. Optionally `subscribe` if you want to test one cursor per topic; that multiplies metadata again, so run it as a separate stage.

## Scaling out clients

Each process shards deterministically. Run one process per Kubernetes Job pod:

```yaml
# Job with parallelism: 8, completions: 8
env:
  - name: JOB_COMPLETION_INDEX   # Kubernetes sets this per pod
```

`-worker-index` defaults to `JOB_COMPLETION_INDEX`, so every pod gets 1/8 of the topic range with no coordinator. Give each pod a distinct `-metrics-port` only if they share a host; in Kubernetes scrape pods directly.

## 5M cluster

```bash
helm install pulsar apache/pulsar -n pulsar --create-namespace \
  -f benchmarks/pulsar/helm/values-oxia.yaml
```

`values-oxia.yaml` enables Oxia, 3 brokers, 3 bookies, 48 Oxia shards, replication factor 3. It is a **starting point**: calibrate broker heap, Oxia `dbCacheSizeMb`/`storageSize`, and shard count after the first ramp stage.

Point the tool at the cluster with `ADMIN`, `SERVICE`, and `CLUSTER` (the chart's cluster name) and run the benchmark from a host that can reach the brokers:

```bash
ADMIN=http://pulsar-broker:8080 \
SERVICE=pulsar://pulsar-broker:6650 \
CLUSTER=pulsar \
STAGES="10000 100000 500000 1000000 2000000 5000000" \
  ./benchmarks/pulsar/run.sh ramp
```

## Caveats

- 5M topics is a multi-node, multi-hour test. The compose stack is for correctness only.
- Creating topics by opening a consumer each also creates subscriptions and loads every broker. This tool creates topics via the admin API and tests cursors separately.
- 5M idle topics is the normal shape; 5M concurrent consumers is not. Keep the active handle count realistic.
- Disable inactive-topic deletion during the run (`brokerDeleteInactiveTopicsEnabled=false`, already set in compose).
- Use non-partitioned v4 topics. Scalable Topics solve per-topic capacity, not millions of independent queues, and add per-topic controllers/segments.
- The `verify` mode samples; list-all on a 5M namespace is expensive.
- On Linux, add `host.docker.internal:host-gateway` to the Prometheus container's `extra_hosts`.
