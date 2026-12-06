#!/usr/bin/env bash
# Gives the console its Clerk configuration: writes the Secret
# changeport/changeport-console-clerk from the git-ignored .env at the
# repository root (variables in .env.sample) and restarts the console when it
# changed. On kind, without .env the console stays unconfigured and refuses
# every API call, which is how CI runs it. An EKS environment's keys are
# named after it, so that dev never signs in with prod's Clerk instance:
# dev's are of Clerk's development instance, prod's of its production one.
# Usage: hack/console-config.sh [kind|dev|prod] (prod also needs CONFIRM=prod)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

env=${1:-kind}
case "$env" in
  kind) prefix="" ;;
  dev | prod)
    # Created by: aws eks update-kubeconfig --name changeport-<env> --alias changeport-<env>
    KUBE_CONTEXT=changeport-$env
    prefix="$(tr "[:lower:]" "[:upper:]" <<<"$env")_"
    ;;
  *) die "unknown environment $env; use kind, dev or prod" ;;
esac
[[ $env != prod || ${CONFIRM:-} == prod ]] || die "configuring prod's console needs CONFIRM=prod"

env_file="$ROOT/.env"
secret=changeport-console-clerk
ensure_kubectl

if [[ ! -f $env_file ]]; then
  [[ $env == kind ]] || die "no .env; see .env.sample"
  log "No .env, so the console stays unconfigured; see .env.sample"
  kubectl -n changeport delete secret "$secret" --ignore-not-found >/dev/null
  exit 0
fi

publishable_key=$(dotenv_value "CLERK_${prefix}PUBLISHABLE_KEY")
# The name Clerk's React quickstart uses.
[[ -n $publishable_key || $env != kind ]] || publishable_key=$(dotenv_value VITE_CLERK_PUBLISHABLE_KEY)
secret_key=$(dotenv_value "CLERK_${prefix}SECRET_KEY")
staff_org=$(dotenv_value "CHANGEPORT_${prefix}STAFF_ORG_ID")

[[ $publishable_key == pk_* ]] || die ".env has no Clerk publishable key for $env (CLERK_${prefix}PUBLISHABLE_KEY=pk_...)"
[[ $secret_key == sk_* ]] || die ".env has no Clerk secret key for $env (CLERK_${prefix}SECRET_KEY=sk_...)"
[[ $staff_org == org_* ]] || die ".env has no staff organization ID for $env (CHANGEPORT_${prefix}STAFF_ORG_ID=org_...)"
if [[ $env == prod && ($publishable_key != pk_live_* || $secret_key != sk_live_*) ]]; then
  die "prod signs in with Clerk's production instance, whose keys start pk_live_ and sk_live_"
fi

# The keys go through files, not command lines, which other users can see.
work=$(umask 077 && mktemp -d)
trap 'rm -rf "$work"' EXIT
printf '%s' "$publishable_key" >"$work/CLERK_PUBLISHABLE_KEY"
printf '%s' "$secret_key" >"$work/CLERK_SECRET_KEY"
printf '%s' "$staff_org" >"$work/CHANGEPORT_STAFF_ORG_ID"
# Server-side apply keeps no copy of the data in an annotation.
kubectl -n changeport create secret generic "$secret" --dry-run=client -o yaml \
  --from-file="$work/CLERK_PUBLISHABLE_KEY" --from-file="$work/CLERK_SECRET_KEY" --from-file="$work/CHANGEPORT_STAFF_ORG_ID" |
  kubectl apply --server-side --field-manager=changeport-console-config -f - >/dev/null

# How the console answers GET /api/config: 200 once it has its
# configuration. On EKS it is reached through the Kubernetes API's service
# proxy, which reports only whether it answered 200.
config_status() {
  if [[ $env == kind ]]; then
    console_config_status
  elif kubectl get --raw /api/v1/namespaces/changeport/services/changeport-console:http/proxy/api/config >/dev/null 2>&1; then
    echo 200
  else
    echo 503
  fi
}

# The console reads its configuration when it starts, so a change restarts
# it; the annotation holds a hash of the configuration, not the keys.
cat "$work/CLERK_PUBLISHABLE_KEY" "$work/CLERK_SECRET_KEY" "$work/CHANGEPORT_STAFF_ORG_ID" >"$work/all"
hash=$(sha256_of "$work/all")
current=$(kubectl -n changeport get deployment changeport-console -o jsonpath='{.spec.template.metadata.annotations.changeport\.io/clerk-config}')
if [[ $hash != "$current" ]]; then
  kubectl -n changeport patch deployment changeport-console --type merge \
    -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"changeport.io/clerk-config\":\"$hash\"}}}}}" >/dev/null
fi
# An EKS console whose image has not been published yet runs no pods
# (deploy/components/eks-images); it starts with the Secret once it is.
if [[ $(kubectl -n changeport get deployment changeport-console -o jsonpath='{.spec.replicas}') == 0 ]]; then
  log "The console of $env has its Clerk configuration, which it reads once its image is published and it runs"
  exit 0
fi
if [[ $hash != "$current" ]]; then
  log "Restarting the console with its Clerk configuration"
  kubectl -n changeport rollout status deployment/changeport-console --timeout=2m >/dev/null
elif [[ $(config_status) != 200 ]]; then
  # The console started while the Secret was missing.
  log "Restarting the console, which started without its Clerk configuration"
  kubectl -n changeport rollout restart deployment/changeport-console >/dev/null
  kubectl -n changeport rollout status deployment/changeport-console --timeout=2m >/dev/null
fi
# After a restart the old console, without its configuration, can still
# answer 503 for a moment while the new one takes over, so this waits for the
# new one rather than judge by the first answer.
status=""
for _ in $(seq 30); do
  status=$(config_status)
  [[ $status == 200 ]] && break
  sleep 2
done
if [[ $env == kind ]]; then
  [[ $status == 200 ]] || die "the console at http://localhost:$CONSOLE_PORT did not take its Clerk configuration (GET /api/config answered $status)"
  log "The console at http://localhost:$CONSOLE_PORT signs in with Clerk"
else
  [[ $status == 200 ]] || die "the console of $env did not take its Clerk configuration (GET /api/config did not answer 200)"
  log "The console of $env signs in with Clerk"
fi
