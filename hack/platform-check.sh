#!/usr/bin/env bash
# Validates every platform overlay against the real Kubernetes API: applies
# the kind overlay to the local kind cluster (creating it if needed), then
# server-side dry-runs the EKS overlays there, which checks them against the
# pinned Kubernetes version and the installed CRDs, with stand-ins for EKS
# Auto Mode's (deploy/kind/eks-crds.yaml). Used by CI.
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

require_tools
ensure_kind
ensure_kubectl
ensure_kind_cluster
"$ROOT/hack/platform-apply.sh" kind

# What EKS Auto Mode installs and the EKS overlays use.
kubectl apply --server-side --field-manager=changeport-platform-check -f deploy/kind/eks-crds.yaml >/dev/null
kubectl wait --for=condition=Established --timeout=1m -f deploy/kind/eks-crds.yaml >/dev/null

for overlay in deploy/overlays/eks-*/; do
  for dir in "$overlay" "${overlay}config"; do
    [[ -d $dir ]] || continue
    log "Dry-running $dir"
    kubectl apply --server-side --dry-run=server --force-conflicts --field-manager=changeport-platform -k "$dir" >/dev/null
  done
done
log "Every platform overlay is valid"
