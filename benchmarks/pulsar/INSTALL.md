# Install Pulsar 5.0.1 + Oxia on the cluster

This is the install guide for the cluster the benchmark targets. The Apache Pulsar Helm chart can deploy Oxia instead of ZooKeeper (`components.oxia: true`, `components.zookeeper: false`). The chart is vendored in this repo at `benchmarks/pulsar/helm/pulsar/`, so no Helm repository access is needed.

**Versions:** this deploys Pulsar **5.0.1** (latest 5.0.x LTS) — both values files set `defaultPulsarImageTag: 5.0.1`, and all rendered Pulsar component images are `apachepulsar/pulsar:5.0.1`. The vendored Helm chart is version **4.8.0**; that is the chart version, not the Pulsar version. The chart's own default `appVersion` is 5.0.0, which the values override.

Two values files are in `benchmarks/pulsar/helm/`:

| File | Use |
|---|---|
| `values-oxia.yaml` | Capacity run: 3 brokers, 3 bookies, 3 Oxia servers, 48 shards, RF 3 |
| `values-oxia-dev.yaml` | Small/dev install: 1 broker, 1 bookie, 1 Oxia, 1 shard, RF 1 — smoke tests only |

Both pin Pulsar **5.0.1** and set `clusterName: pulsar`.

## Prerequisites

- Kubernetes **1.25+**, Helm 3, `kubectl` configured for the target cluster.
- A default StorageClass that can provision the PVC sizes, or set the storage classes/keys in your values (see "Storage" below).
- Capacity for the values file you choose. The full values request roughly 36 CPU / 120Gi from brokers and bookies plus Oxia limits up to 24 CPU / 48Gi (plus proxy, toolset and the monitoring stack if left enabled); the dev values are ~4 CPU / 7Gi. Check the nodes can schedule it, and note the chart's anti-affinity may require one node per replica. For clusters with fewer nodes than replicas set `affinity.anti_affinity: false` in your values.
- For the 5M run, use a dedicated cluster or confirm it is safe to use: 5M topics affects Oxia metadata, broker state, and BookKeeper ledgers for the whole cluster.
- Do not run the 5M install on a cluster shared with other workloads without coordinating.
- **Monitoring:** by default the chart's dependency set (`victoria-metrics-k8s-stack.enabled: true`) deploys VictoriaMetrics operator/VMSingle/VMAgent, Grafana, node-exporter and kube-state-metrics alongside Pulsar. If the dev cluster already has monitoring, see "Monitoring" below before installing.

Auth/TLS are **disabled** in both values files (the chart default). The benchmark then needs no token. If auth/TLS is enabled in your install, see "Auth and TLS" below.

## Step 1 — Use the vendored chart

The chart lives at `benchmarks/pulsar/helm/pulsar/`: **Apache Pulsar Helm chart 4.8.0** (`appVersion` 5.0.0, Apache-2.0), extracted from the upstream `pulsar-4.8.0.tgz`, with its `victoria-metrics-k8s-stack` 0.72.6 dependency already included. `helm install` uses the local directory directly; do not run `helm repo add`.

```bash
helm show values benchmarks/pulsar/helm/pulsar | less   # optional: inspect defaults
```

The values files override the image tag to Pulsar `5.0.1`. Chart provenance and upgrade notes are in `benchmarks/pulsar/helm/README.md`.

## Step 2 — Review the values

Open `benchmarks/pulsar/helm/values-oxia.yaml` (or `values-oxia-dev.yaml`). The important keys:

| Key | Meaning |
|---|---|
| `clusterName` | Pulsar cluster name. `pulsar` here; **must match `CLUSTER` when running `bench -mode setup`**. |
| `components.oxia` / `components.zookeeper` | `true` / `false` to use Oxia. |
| `defaultPulsarImageTag` | `5.0.1`. |
| `oxia.initialShardCount`, `oxia.replicationFactor` | Oxia shard count and replication factor. Set before first install; change deliberately. |
| `oxia.server.replicas`, `storageSize`, `dbCacheSizeMb`, `cpuLimit`, `memoryLimit` | Oxia capacity. |
| `broker.replicaCount`, `resources`, `configData` | Broker count, resources, and broker config (heap, lookup/load throttles, inactive-topic deletion off). |
| `bookkeeper.replicaCount`, `resources`, `volumes` | Bookie count, resources, journal/ledger PVC sizes. |
| `proxy.replicaCount` | Client-facing proxy replicas (default 3; 1 in the dev file). |

For the dev install, the values use 1 replica, 1 Oxia shard, RF 1, smaller heap/PVCs, and 10Gi journal/ledger volumes.

### Storage

If the cluster has no default StorageClass, set the storage class in your values (or with `--set`):

```yaml
oxia:
  server:
    storageClassName: <storage-class>
bookkeeper:
  volumes:
    journal:
      storageClassName: <storage-class>
    ledgers:
      storageClassName: <storage-class>
```

The chart defaults BookKeeper volumes to `local_storage: true`; check the chart's `values.yaml` if you want dynamically provisioned volumes instead. Decide PVC sizes before install — expanding them later depends on the StorageClass.

## Step 3 — Install

Run from the Armada checkout so the relative values path resolves, or use an absolute path.

Full capacity values:

```bash
helm install pulsar benchmarks/pulsar/helm/pulsar \
  -n pulsar --create-namespace \
  -f benchmarks/pulsar/helm/values-oxia.yaml \
  --timeout 15m
```

Small dev values:

```bash
helm install pulsar benchmarks/pulsar/helm/pulsar \
  -n pulsar --create-namespace \
  -f benchmarks/pulsar/helm/values-oxia-dev.yaml \
  --timeout 15m
```

Vendoring the chart removes the Helm repository dependency, but the cluster still has to pull the container images (Pulsar `5.0.1`, Oxia, and the BookKeeper/monitoring helper images if enabled). If those registries are blocked, mirror the images and override `defaultPulsarImageRepository` / `defaultPulsarImageTag`, `images.oxia.repository` / `images.oxia.tag`, and the monitoring stack image values.

The chart's quickstart also runs `./scripts/pulsar/prepare_helm_release.sh -n pulsar -k pulsar -c` from a clone of `apache/pulsar-helm-chart` to generate JWT secrets. That is only needed when enabling JWT auth/TLS; with auth disabled (our values) the base install works without it. Do not worry if the pre-install hooks are skipped.

### Monitoring

The chart default installs its own monitoring stack. If the dev cluster already has Prometheus/monitoring and you want to avoid that, add to your values (or pass with `--set`):

```yaml
victoria-metrics-k8s-stack:
  enabled: false
```

With the stack disabled the chart renders standard `monitoring.coreos.com/v1` `PodMonitor` resources instead, which requires the Prometheus Operator CRDs to already exist in the cluster. If the cluster has neither Prometheus Operator CRDs nor the VictoriaMetrics stack, also disable the component monitors:

```yaml
oxia:
  server:
    podMonitor:
      enabled: false
  coordinator:
    podMonitor:
      enabled: false
bookkeeper:
  podMonitor:
    enabled: false
autorecovery:
  podMonitor:
    enabled: false
broker:
  podMonitor:
    enabled: false
proxy:
  podMonitor:
    enabled: false
```

The benchmark's own metrics endpoint (`:9100/metrics`) is independent of this; you can always `curl` it or scrape the dev pod directly.

## Step 4 — Wait and verify

```bash
kubectl -n pulsar get pods
kubectl -n pulsar wait --timeout=15m --for=condition=ready pod -l component=proxy
kubectl -n pulsar get svc | grep -E 'pulsar-(broker|proxy|oxia)'
kubectl -n pulsar get pvc
```

All PVCs should be `Bound`. The pods should include `oxia` server and coordinator, `bookie`, `broker`, `proxy`, `toolset`.

Confirm the brokers are using Oxia:

```bash
kubectl -n pulsar get pods | grep broker
kubectl -n pulsar logs <broker-pod> | grep -i -E 'metadataStoreUrl|oxia' | head
```

Run a broker health check from the toolset pod:

```bash
kubectl -n pulsar get pods -l component=toolset
kubectl -n pulsar exec -it <toolset-pod> -- bin/pulsar-admin brokers healthcheck
```

Expected service endpoints (release `pulsar` in namespace `pulsar`):

| Service | Port | Use |
|---|---|---|
| `pulsar-broker` | 8080 | Admin REST API (`ADMIN`) |
| `pulsar-proxy` | 6650 | Binary Pulsar protocol for clients (`SERVICE`) |
| `pulsar-oxia` | 6648 | Oxia public endpoint |

From a dev pod in the same cluster, use the service DNS names (FQDN if the pod is in another namespace):

```bash
export ADMIN=http://pulsar-broker.pulsar.svc.cluster.local:8080
export SERVICE=pulsar://pulsar-proxy.pulsar.svc.cluster.local:6650
export CLUSTER=pulsar
```

From a host (small debugging runs only; not for 5M or 10k connections):

```bash
kubectl -n pulsar port-forward svc/pulsar-proxy 6650:6650 &
kubectl -n pulsar port-forward svc/pulsar-broker 8080:8080 &
export ADMIN=http://localhost:8080 SERVICE=pulsar://localhost:6650 CLUSTER=pulsar
```

Then create the benchmark tenant/namespace and start with the smoke test (see `TESTING.md`):

```bash
/tmp/pulsar-bench -mode setup -admin "$ADMIN" -tenant public -namespace default -cluster "$CLUSTER"
curl -fsS "$ADMIN/admin/v2/brokers/health" && echo
```

`setup` is idempotent: 409 on an existing tenant/namespace is treated as success. If it fails with "cluster not found", `CLUSTER` does not match the chart's `clusterName`.

## Auth and TLS

The values files leave auth/TLS off. If you enable them:

1. Run the chart's `prepare_helm_release.sh` (or `auth.authentication.jwt.generateSecrets.enabled: true`).
2. Create the benchmark tenant/namespace with `pulsar-admin`/the toolset (or your existing admin client) and get a token.
3. Set the benchmark env vars: `TOKEN_FILE`, `TLS_CA` (and `LISTENER_NAME` if your lookup returns a non-default listener), and use `https://` for `ADMIN` and `pulsar+ssl://` for `SERVICE`.

## Step 5 — Uninstall / fresh install

```bash
helm uninstall pulsar -n pulsar
kubectl -n pulsar get pvc
```

`helm uninstall` removes the workloads; PVCs may remain. For a completely fresh Oxia/BookKeeper state (this **deletes all topics and cursors**):

```bash
kubectl -n pulsar delete pvc -l app.kubernetes.io/instance=pulsar
kubectl delete namespace pulsar   # if the namespace is dedicated to Pulsar
```

## Troubleshooting

| Symptom | Check |
|---|---|
| Pods `Pending` | Node capacity/anti-affinity; `kubectl -n pulsar describe pod <pod>`. For fewer nodes than replicas, set `affinity.anti_affinity: false`. |
| PVCs `Pending` | StorageClass exists and supports the requested size; `kubectl -n pulsar describe pvc <pvc>`. Set the storage class keys from "Storage". |
| Oxia not Ready | `kubectl -n pulsar logs <oxia-pod>`; `replicationFactor` must be <= Oxia server replicas. |
| Brokers not Ready | Check Oxia and bookie logs; bookie must be up before topics work. `kubectl -n pulsar logs <bookie-pod>`. |
| `setup` fails / tenant create error | `CLUSTER` must equal the chart's `clusterName` (`pulsar` in our values). Check admin connectivity: `curl -fsS "$ADMIN/admin/v2/brokers/health"`. |
| Toolset not found | `kubectl -n pulsar get pods -l component=toolset`; the pod name is `<release>-toolset-0`. |
| Chart version / provenance | Vendored chart is Apache Pulsar Helm chart `4.8.0` at `benchmarks/pulsar/helm/pulsar`; see `benchmarks/pulsar/helm/README.md` for upgrade steps. |
