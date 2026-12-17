# Vendored Pulsar Helm chart

`pulsar/` is the upstream **Apache Pulsar Helm chart 4.8.0** (chart `appVersion` 5.0.0, Apache-2.0), vendored so installs do not need access to `https://pulsar.apache.org/charts`.

The chart version `4.8.0` is the Helm chart's version, not the Pulsar version. The values files `../values-oxia.yaml` and `../values-oxia-dev.yaml` set `defaultPulsarImageTag: 5.0.1`, so the deployed Pulsar image is **5.0.1** (latest 5.0.x LTS) on every component; the chart's own default `appVersion` is 5.0.0.

- Source: `https://downloads.apache.org/pulsar/helm-chart/4.8.0/pulsar-4.8.0.tgz`
- Contains the chart's `victoria-metrics-k8s-stack` 0.72.6 dependency under `pulsar/charts/`.
- `README.md` in the parent directory, `../INSTALL.md`, and `../TESTING.md` cover usage; values overrides live next to this file (`values-oxia.yaml`, `values-oxia-dev.yaml`).

Do not edit files under `pulsar/`. Keep local changes in the values files so upgrading stays a straight replacement.

## Upgrade

```bash
curl -fsSLO https://downloads.apache.org/pulsar/helm-chart/<version>/pulsar-<version>.tgz
tar -xzf pulsar-<version>.tgz
rm -rf benchmarks/pulsar/helm/pulsar
mv pulsar benchmarks/pulsar/helm/pulsar

# Verify both values files still render against the new chart
helm template pulsar benchmarks/pulsar/helm/pulsar -n pulsar \
  -f benchmarks/pulsar/helm/values-oxia-dev.yaml >/dev/null
helm template pulsar benchmarks/pulsar/helm/pulsar -n pulsar \
  -f benchmarks/pulsar/helm/values-oxia.yaml >/dev/null
```

If the chart metadata changed, update the version/source notes above and the chart version in `../INSTALL.md`.

## License

The vendored chart retains its upstream `LICENSE` and `NOTICE` files.

## Monitoring CRDs

The chart's default monitoring dependency (`victoria-metrics-k8s-stack.enabled: true`) includes the VictoriaMetrics operator and its CRD templates. If you disable that stack, the chart renders Prometheus Operator `PodMonitor` resources instead, which require those CRDs in the cluster; or disable the component PodMonitors as described in `../INSTALL.md`.
