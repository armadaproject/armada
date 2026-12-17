# Pulsar topic-scale benchmark

Answers one question: **can Pulsar hold millions of independent `(queue, jobset)`-style topics, and at what cost?**

Redis streams are cheap keys; a Pulsar topic is a managed ledger plus metadata plus broker state. So this measures the workload, not per-topic parity:

- bulk-create a large catalog of non-partitioned topics,
- sample them for on-demand lookup/load/subscribe latency,
- hold thousands of producer/consumer handles,
- churn cold topics,
- restart the broker and measure recovery,
- clean up and verify metadata is reclaimed.

See [INSTALL.md](INSTALL.md) for installing Pulsar 5.0.1 + Oxia on the cluster, and [TESTING.md](TESTING.md) for the full step-by-step test runbook (T0 pre-flight through T8 cleanup).

## Versions

- Pulsar **5.0.1** (latest 5.0.x LTS), pinned via `defaultPulsarImageTag: 5.0.1` in both values files.
- The vendored Helm chart is version **4.8.0** — that is the chart's own version, not the Pulsar version. Its default `appVersion` is 5.0.0; our values override the image tag so every Pulsar component runs `apachepulsar/pulsar:5.0.1`.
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
  helm/values-oxia-dev.yaml small single-node dev install
  helm/pulsar/             vendored Apache Pulsar Helm chart 4.8.0
  helm/README.md           chart provenance and upgrade notes
  INSTALL.md               how to install Pulsar 5.0.1 + Oxia on the cluster
  prometheus/prometheus.yml scrape config for workers + Pulsar + Oxia
  Dockerfile               scratch image for in-cluster workers
  k8s/worker-job.yaml      Indexed Job example (multi-worker sharding)
  run.sh                   staged orchestration
  TESTING.md               step-by-step test runbook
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

## Run from a dev pod (existing dev cluster)

If your dev pod has the Armada checkout and Go, you don't need compose, an image, or a Job. Build in the pod and point the tool at the dev cluster's Pulsar endpoints:

```bash
go build -o /tmp/pulsar-bench ./benchmarks/pulsar
export BENCH_BIN=/tmp/pulsar-bench

# Use the same endpoints the Armada components in the dev cluster use.
export ADMIN=http://pulsar-broker.<namespace>:8080
export SERVICE=pulsar://pulsar-proxy.<namespace>:6650
export CLUSTER=<dev-cluster-name>

# If auth/TLS is enabled:
export TOKEN_FILE=/path/to/jwt-token
export TLS_CA=/path/to/ca.crt
# export TLS_INSECURE=true          # testing only
# export LISTENER_NAME=external     # only if the client must use a non-default listener

curl -fsS "$ADMIN/admin/v2/brokers/health" && echo
```

With TLS use `https://` for `ADMIN` and `pulsar+ssl://` for `SERVICE`. `TOKEN_FILE` is sent as the admin `Authorization: Bearer` header and used by the Pulsar client (`NewAuthenticationTokenFromFile`); `TLS_CA` is used for both.

Then run the stages directly from the pod:

```bash
TOTAL=5000000 STAGES="10000 100000 500000 1000000 2000000 5000000" ./benchmarks/pulsar/run.sh ramp
TOTAL=5000000 HANDLES=1000 CLIENT_INSTANCES=100 ./benchmarks/pulsar/run.sh traffic 10m
TOTAL=5000000 CHURN_CONCURRENCY=256 ./benchmarks/pulsar/run.sh churn 10m
TOTAL=5000000 ./benchmarks/pulsar/run.sh verify
TOTAL=5000000 ./benchmarks/pulsar/run.sh cleanup
```

For multiple client processes from the same pod, run the binary N times with `-worker-index i -workers-total N` and a distinct `-metrics-port` per process, or raise `CLIENT_INSTANCES` within one process. Check the pod's `ulimit -n` and memory before pushing to 10k connections; if the dev pod is too small, use the worker Job below to spread the same shards across pods.

## Scaling out clients (Kubernetes Job)

If you want the sharded workers to run as pods in the dev cluster, build the image and push it to the registry your cluster pulls from:

```bash
IMAGE=registry.example.com/your-team/pulsar-bench:dev ./benchmarks/pulsar/run.sh image
docker push registry.example.com/your-team/pulsar-bench:dev
```

Edit `k8s/worker-job.yaml` so `namespace`, `image`, and the Pulsar service names/`-cluster` match your dev cluster.

`k8s/worker-job.yaml` is an Indexed Job with 8 workers that bulk-creates 5M topics. Kubernetes sets `JOB_COMPLETION_INDEX` per pod, and the binary uses it as `-worker-index`, so every pod takes 1/8 of the range with no coordinator.

```bash
kubectl apply -f benchmarks/pulsar/k8s/worker-job.yaml
kubectl -n pulsar get pods -l app=pulsar-bench -w
```

For `produce`, `consume`, `connections`, or `churn`, edit the pod args in the manifest `(-mode=..., -handles=..., -client-instances=..., -duration=...)` and create a new Job (change `metadata.name`). Keep `completions`, `parallelism`, and `-workers-total` in sync. The pod template carries Prometheus scrape annotations on port 9100.

At 10k handles use e.g. 10 pods × `-handles=1000`; for 10k TCP connections use `-mode=connections -client-instances=1000` on 10 pods (or 10k client instances on one host, which is much heavier).

## 5M cluster (Helm)

If your dev cluster already runs a suitable Pulsar + Oxia deployment, skip this section and use its endpoints in "Run from a dev pod" above. For the complete install walkthrough — prerequisites, storage classes/PVCs, verification, auth/TLS, uninstall and troubleshooting — see [INSTALL.md](INSTALL.md).

Quick version using the vendored chart (no Helm repo access needed):

```bash
helm install pulsar benchmarks/pulsar/helm/pulsar \
  -n pulsar --create-namespace \
  -f benchmarks/pulsar/helm/values-oxia.yaml --timeout 15m
kubectl -n pulsar wait --timeout=15m --for=condition=ready pod -l component=proxy
```

`values-oxia.yaml` sets `clusterName: pulsar`, enables Oxia, 3 brokers, 3 bookies, 48 Oxia shards, replication factor 3. It is a **starting point**: calibrate broker heap, Oxia `dbCacheSizeMb`/`storageSize`, and shard count after the first ramp stage. `values-oxia-dev.yaml` is a smaller single-node install for dev clusters and smoke tests.

The proper way to run the large stages is from inside the cluster with the worker Job (service names `pulsar-broker:8080` and `pulsar-proxy:6650`). For small local stages you can port-forward and run `run.sh` from the host:

```bash
kubectl -n pulsar port-forward svc/pulsar-proxy 6650:6650 &
kubectl -n pulsar port-forward svc/pulsar-broker 8080:8080 &
ADMIN=http://localhost:8080 SERVICE=pulsar://localhost:6650 CLUSTER=pulsar \
  STAGES="10000 100000 500000" ./benchmarks/pulsar/run.sh ramp
```

At 5M do not use port-forward: it is a single tunnel and will bottleneck the clients and hide real broker connection behaviour.

Broker failure test on Helm (the `run.sh chaos` helper only knows the compose stack):

```bash
kubectl -n pulsar delete pod pulsar-broker-0
# or, for a rolling restart of all brokers:
kubectl -n pulsar rollout restart statefulset/pulsar-broker
```

## Reading the results

Scrape the worker metrics (JSON reports are also in `results/` for host runs) and the cluster metrics during each stage:

```promql
# topic creation rate and p99 latency
sum(rate(pulsar_bench_topics_created_total[1m]))
histogram_quantile(0.99, sum(rate(pulsar_bench_topic_create_latency_seconds_bucket[1m])) by (le))

# topic catalog and lookup/load pressure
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
```

Also watch Oxia op rate/latency/disk/shard health, broker heap/GC/CPU and FDs, and BookKeeper ledger count. A stage passes if the broker and Oxia stay healthy, lookup/load p99 stays within your target, and connections recover after the restart without unbounded failures.

## Caveats

- 5M topics is a multi-node, multi-hour test. The compose stack is for correctness only.
- Creating topics by opening a consumer each also creates subscriptions and loads every broker. This tool creates topics via the admin API and tests cursors separately.
- 5M idle topics is the normal shape; 5M concurrent consumers is not. Keep the active handle count realistic.
- Disable inactive-topic deletion during the run (`brokerDeleteInactiveTopicsEnabled=false`, already set in compose).
- Use non-partitioned v4 topics. Scalable Topics solve per-topic capacity, not millions of independent queues, and add per-topic controllers/segments.
- The `verify` mode samples; list-all on a 5M namespace is expensive.
- On Linux, add `host.docker.internal:host-gateway` to the Prometheus container's `extra_hosts`.
