#!/usr/bin/env bash
# Proves the per-customer approach end to end on kind, in eight suites that
# CI runs on separate clusters, as the failover test freezes a zone. The core
# suite: the
# provisioning service creates a second customer's namespace and Kafka cluster
# from the same template as the demo cluster, protected from deletion, while
# the demo cluster is smoke tested; both clusters pass the smoke test side by
# side, and the metrics test checks that both customers' brokers are scraped
# with their tenant. The deletion protection test checks that the second
# customer cannot be deleted until protection is turned off, deprovisions it,
# and checks that its tiered storage outlives it until the purge. Then the
# agent test checks that the Kafka agent tiers new topics, the lag test checks
# its consumer lag in seconds, the client telemetry test checks that a
# producer's own metrics reach the metrics store, the console access test
# checks what the console may read and do on a customer's cluster, the console
# test opens the console as a browser does, the tiered storage test offloads a
# topic of the demo customer to the object store and reads it back, the host
# access test produces and consumes as an application on this machine, the
# connection guide test runs the examples of site/content/docs/connecting.md, the
# Postgres test checks the database that stands in for a customer's in the
# Postgres CDC source, and the CDC runtime test checks that a customer's
# first source brings Kafka Connect and the schema registry, and the last
# takes them. The failover suite freezes a zone and drains a broker of a
# three-zone customer under load, then freezes one of its brokers until
# alerting pages, and the page resolves once it is back. The cdc suite takes a Postgres CDC source
# of the demo customer from created through streaming and paused to deleted,
# then makes the database lose a source's slot and recovers it as the
# runbook says, leaves a hanging transaction on Kafka Connect's offsets
# topic for the transactions controller to end, and reads a Postgres
# source's topic and a custom source's with the examples of
# site/content/docs/reading-sources.md (hack/reading-sources-test.sh). The sources suite writes
# topics as custom sources of the demo customer, rotates their passwords and
# deletes them (hack/custom-source-test.sh), then runs the producer examples
# of site/content/docs/custom-sources.md (hack/custom-source-examples-test.sh).
# The destinations suite lands a source's tables in a
# Snowflake destination of the test account (hack/snowflake-sink-test.sh),
# then proves that every row lands exactly once, from topics of three
# partitions, while the sink, the Connect worker and a broker are killed and
# Snowflake refuses for a minute (hack/snowflake-exactly-once-test.sh), then
# that a streaming destination lands every change within a minute, sends
# Snowflake nothing while quiet and stops tables one by one
# (hack/snowflake-streaming-test.sh), then that a destination's row counts
# match under writes and tell a lost row from a dropped partition
# (hack/snowflake-row-count-test.sh), then
# lands a custom source's topics from where they joined, exactly once
# through a sink killed mid-merge, stopping at messages that break the
# source's rules until they are skipped (hack/snowflake-custom-sink-test.sh);
# without the test account it skips.
# The alerts suite sets the demo customer's source thresholds
# and stalls one of its sources until its alerts fire (hack/cdc-alerts-test.sh), then
# changes a source's table until its schema change alert fires, and
# acknowledges the changes (hack/cdc-schema-test.sh), and then those of a
# topic two custom sources write (hack/custom-schema-test.sh). The debezium suite
# checks that the Connect image's Debezium writes schemas consumers of the
# image at DEBEZIUM_BASE (default origin/main) read, and the other way round
# (hack/debezium-upgrade-test.sh). The chaos suite crashes a three-broker customer's active
# controller, cuts one broker off the others, and takes down the Kafka agent,
# the provisioning controller, the Strimzi operator and tiered storage's
# object store, each at the worst moment, under load (hack/chaos-test.sh).
# SUITE=core, failover, cdc, sources, destinations, chaos, alerts or debezium runs one
# (default: all eight, one after the other). Set KEEP=1 to keep the customers. Run just dev-up first.
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-acme}
DEMO_CUSTOMER=${DEMO_CUSTOMER:-demo}

ensure_kind
ensure_kubectl
cluster_exists || die "kind cluster $CLUSTER_NAME does not exist; run just dev-up first"
# A full disk shows up as obscure failures deep in a test, such as the
# object store refusing tiered storage uploads.
check_docker_disk

SUITE=${SUITE:-all}
case $SUITE in
core | failover | cdc | sources | destinations | chaos | alerts | debezium | all) ;;
*) die "SUITE must be core, failover, cdc, sources, destinations, chaos, alerts, debezium or all, not $SUITE" ;;
esac

core_suite() {
  # The second customer's cluster gets ready while the demo is tested.
  log "Provisioning customer $customer"
  provisioner provision -customer "$customer" -deletion-protection
  "$ROOT/hack/smoke-test.sh" "$DEMO_CUSTOMER"
  provisioner provision -customer "$customer" -deletion-protection -wait -timeout 10m
  "$ROOT/hack/smoke-test.sh" "$customer"

  log "Kafka clusters by tenant"
  kubectl get kafka -A -L changeport.io/tenant
  local c warnings missing
  for c in "$customer" "$DEMO_CUSTOMER"; do
    warnings=$(kubectl -n "customer-$c" get kafka "$c" \
      -o jsonpath='{range .status.conditions[?(@.type=="Warning")]}{.reason}: {.message}{"\n"}{end}')
    [[ -z "$warnings" ]] || die "Kafka cluster of customer $c reports warnings:"$'\n'"$warnings"
  done

  "$ROOT/hack/metrics-test.sh"

  log "Checking that every image was preloaded"
  missing=$(kubectl get pods -A -o jsonpath='{range .items[*]}{.metadata.namespace}{range .spec.initContainers[*]}{" "}{.image}{end}{range .spec.containers[*]}{" "}{.image}{end}{"\n"}{end}' |
    awk '$1 != "kube-system" && $1 != "local-path-storage" { for (i = 2; i <= NF; i++) print $i }' | sort -u |
    grep -vxF -f <(printf '%s\n' "${KIND_PRELOAD_IMAGES[@]}" "${KIND_CONTROL_PLANE_IMAGES[@]}" "$(content_tag "$KAFKA_IMAGE")" "$(content_tag "$AGENT_IMAGE")" "$(content_tag "$CONNECT_IMAGE")" "$(content_tag "$REGISTRY_GATEWAY_IMAGE")" "$(content_tag "$SINK_IMAGE")" "$(content_tag "$PROVISIONER_IMAGE")" "$(content_tag "$CONSOLE_IMAGE")") || true)
  [[ -z "$missing" ]] || die "pods run images that are not built or preloaded by hack/lib.sh:"$'\n'"$missing"

  if [[ ${KEEP:-0} != 1 ]]; then
    "$ROOT/hack/deletion-protection-test.sh" "$customer"
  fi

  "$ROOT/hack/agent-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/lag-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/client-telemetry-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/console-access-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/console-test.sh"
  "$ROOT/hack/tiered-storage-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/replay-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/usage-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/host-access-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/connecting-guide-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/postgres-test.sh"
  "$ROOT/hack/cdc-runtime-test.sh" "$DEMO_CUSTOMER"
}

if [[ $SUITE == core || $SUITE == all ]]; then core_suite; fi
if [[ $SUITE == failover || $SUITE == all ]]; then
  # The alerting test freezes a broker of the failover test's customer, and
  # deprovisions it then.
  KEEP=1 "$ROOT/hack/failover-test.sh" ha
  # Three brokers replicate every byte, which usage must not count again.
  "$ROOT/hack/usage-test.sh" ha
  "$ROOT/hack/alerting-test.sh" ha
fi
if [[ $SUITE == chaos || $SUITE == all ]]; then
  "$ROOT/hack/chaos-test.sh" chaos
fi
if [[ $SUITE == cdc || $SUITE == all ]]; then
  "$ROOT/hack/cdc-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/cdc-recovery-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/hanging-transaction-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/reading-sources-test.sh" "$DEMO_CUSTOMER"
fi
if [[ $SUITE == sources || $SUITE == all ]]; then
  "$ROOT/hack/custom-source-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/custom-source-examples-test.sh" "$DEMO_CUSTOMER"
fi
if [[ $SUITE == destinations || $SUITE == all ]]; then
  "$ROOT/hack/snowflake-sink-test.sh" "$DEMO_CUSTOMER"
  PARTITIONS=3 "$ROOT/hack/snowflake-exactly-once-test.sh" "$DEMO_CUSTOMER"
  MINUTES=3 "$ROOT/hack/snowflake-streaming-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/snowflake-row-count-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/snowflake-custom-sink-test.sh" "$DEMO_CUSTOMER"
fi
if [[ $SUITE == alerts || $SUITE == all ]]; then
  "$ROOT/hack/cdc-alerts-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/cdc-schema-test.sh" "$DEMO_CUSTOMER"
  "$ROOT/hack/custom-schema-test.sh" "$DEMO_CUSTOMER"
fi
if [[ $SUITE == debezium || $SUITE == all ]]; then
  "$ROOT/hack/debezium-upgrade-test.sh" "$DEMO_CUSTOMER" "${DEBEZIUM_BASE:-origin/main}"
fi
log "End-to-end test passed ($SUITE)"
