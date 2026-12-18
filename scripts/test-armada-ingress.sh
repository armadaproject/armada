#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
for template in ingress ingressrest; do
    render() {
        helm template test deployment/armada --show-only "templates/$template.yaml" \
            --set 'hostnames[0]=armada.example.test' "$@"
    }

    shared=$(render --set clusterIssuer=shared)
    grep -q 'certmanager.k8s.io/cluster-issuer: shared' <<< "$shared"
    grep -q 'cert-manager.io/cluster-issuer: shared' <<< "$shared"

    issuer='ingress.annotations.cert-manager\.io/issuer=local'
    local_issuer=$(render --set-string "$issuer")
    grep -q 'cert-manager.io/issuer: local' <<< "$local_issuer"
    if grep -q 'cluster-issuer:' <<< "$local_issuer"; then
        echo "Unexpected ClusterIssuer on $template" >&2
        exit 1
    fi

    if render >/dev/null 2>&1 || render --set clusterIssuer=shared --set-string "$issuer" >/dev/null 2>&1; then
        echo "Expected exactly one issuer on $template" >&2
        exit 1
    fi
done
