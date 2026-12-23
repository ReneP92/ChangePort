#!/usr/bin/env bash
# Tests what Changeport tells a customer about the schema changes of a topic
# their custom sources write (docs/custom-sources.md, "Schema-change
# warnings"), end to end on kind. Two sources write one topic, and a program
# registers versions of its value's schema through the registry gateway, as a
# serializer does: a field added is on the timeline alone; a decimal's new
# scale and a renamed field, which the registry's rules allow, are kept
# once for the topic as dangerous, and raise
# CustomSourceSchemaChangeBreaking; acknowledged once, as the console does,
# they no longer alert; a provisioner restart repeats nothing; and the
# topic's history stays while a source writes it, and goes with the last.
# Usage: hack/custom-schema-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
run=$RANDOM
shop="schema-shop-$run"
returns="schema-returns-$run"
topic="Schema.Orders-$run"
console="system:serviceaccount:changeport:changeport-console"
work=$(mktemp -d)

ensure_kubectl
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" --command-config /config/client.properties "${@:2}"; }
# Calls the registry itself, in its pod, which the gateway keeps custom
# sources' schemas from being deleted through.
registry() { kubectl -n "$namespace" exec deploy/changeport-registry -- curl -sf -m 10 "http://localhost:8080/apis/ccompat/v7$1" "${@:2}"; }
# Prints the name of the topic's TopicSchemas, one per topic.
history_name() {
  kubectl -n "$namespace" get topicschemas -o json | jq -r --arg topic "$topic" '.items[] | select(.spec.topic == $topic) | .metadata.name'
}
topic_history() { kubectl -n "$namespace" get topicschemas "$name" -o json; }
# Prints the changes kept, in order, such as "value 3 Dangerous".
kept() { topic_history | jq -r '[.status.schemaChanges[]? | "\(.part | ascii_downcase) \(.version) \(.severity)"] | join(", ")'; }
# Prints the topic's schema.changed events on the timeline, oldest first, one
# JSON object a line.
events() {
  local query
  query=$(jq -rn --arg tenant "$customer" --arg topic "$topic" '"tenant:\($tenant | @json) kind:\"schema.changed\" topic:\($topic | @json) | sort by (_time)" | @uri')
  kubectl get --raw "/api/v1/namespaces/metrics/services/victoria-logs:http/proxy/select/logsql/query?query=$query"
}
# Registers a version of the value of an order with the fields given, as
# source shop's program does.
register_order() {
  local schema status
  schema=$(jq -cn --argjson fields "[$1]" '{type: "record", name: "Order", namespace: "test.changeport", fields: ([{name: "id", type: "long"}] + $fields)} | {schema: tojson}')
  status=$(register value "$schema")
  [[ $status == 200 ]] || die "the registry answers $status to $schema: $(cat "$work/answer")"
}
register() {
  docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" -s -m 10 --cacert /config/ca.crt \
    -u "source-$shop:$shop_password" -H 'Content-Type: application/vnd.schemaregistry.v1+json' -w '\n%{http_code}' \
    -X POST --data-binary "$2" "https://$REGISTRY_HOST/subjects/$topic-$1/versions" >"$work/answer"
  tail -1 "$work/answer"
}
decimal() { echo "{\"name\":\"price\",\"type\":{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":12,\"scale\":$1}}"; }
optional() { echo "{\"name\":\"$1\",\"type\":[\"null\",\"string\"],\"default\":null}"; }
# Waits up to 2 minutes until the topic's value is at a version, and its
# events number count.
wait_version() {
  local version=$1 count=$2 got="" seen=0
  for _ in $(seq 60); do
    got=$(topic_history | jq -r '.status.schemaVersions.value // 0')
    seen=$(events | grep -c . || true)
    [[ $got == "$version" && $seen -ge $count ]] && break
    sleep 2
  done
  [[ $got == "$version" ]] || die "the topic's value is at version $got after 2 minutes, not $version"
  [[ $seen -eq $count ]] || die "the timeline has $seen schema changes of $topic, not $count:"$'\n'"$(events)"
}
create_source() {
  kubectl create --as "$console" -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $1, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$topic]}
SOURCE
}
wait_ready() {
  kubectl -n "$namespace" wait --for=condition=Ready "customsource/$1" --timeout=3m >/dev/null ||
    die "source $1 is not ready: $(kubectl -n "$namespace" get customsource "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}')"
}
cleanup() {
  for subject in "$topic-value" "$topic-key"; do
    registry "/subjects/$subject" -X DELETE >/dev/null 2>&1 || true
    registry "/subjects/$subject?permanent=true" -X DELETE >/dev/null 2>&1 || true
  done
  kubectl -n "$namespace" delete customsource "$shop" "$returns" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  if [[ -n ${bootstrap:-} ]]; then
    for _ in $(seq 20); do
      kafka kafka-topics.sh --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  fi
  rm -rf "$work"
}
trap cleanup EXIT

log "Schema change test of custom sources for customer $customer: $shop and $returns write topic $topic"
[[ $(kubectl -n "$namespace" get alertsettings alerts -o jsonpath='{.spec.sourceSchemaChange.enabled}' 2>/dev/null) != false ]] ||
  die "customer $customer turned the schema change alert off"
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")
kafka kafka-topics.sh --create --topic "$topic" --partitions 1 >/dev/null
create_source "$shop"
create_source "$returns"
wait_ready "$shop"
wait_ready "$returns"
kubectl -n "$namespace" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
prepare_registry_client "$customer" "$work"
shop_password=$(kubectl -n "$namespace" get secret "source-$shop" -o jsonpath='{.data.password}' | base64 -d)
wait_registry_sign_in "source-$shop" "$shop_password"
name=$(history_name)
[[ -n $name && $name != *$'\n'* ]] || die "topic $topic has not one history, but: ${name:-none}"

log "The topic's first schemas are its baseline, with no changes"
[[ $(register key '{"schema":"{\"type\":\"record\",\"name\":\"OrderKey\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"}') == 200 ]] ||
  die "the registry refused the key: $(cat "$work/answer")"
register_order "$(decimal 2), $(optional status)"
wait_version 1 0
[[ -z $(kept) ]] || die "the topic's baseline keeps changes: $(kept)"

log "A field added is on the timeline, and kept nowhere else"
register_order "$(decimal 2), $(optional status), $(optional note)"
wait_version 2 1
events | tail -1 | jq -e --arg topic "$topic" '._msg == "Topic \($topic) changed: field note was added. Consumers on either schema read every message."' >/dev/null ||
  die "the added field's event says: $(events | tail -1)"
[[ -z $(kept) ]] || die "the topic keeps a safe change: $(kept)"

log "A decimal's new scale is dangerous, once for the topic, and alerts within 3 minutes"
dangerous=$(date +%s)
register_order "$(decimal 4), $(optional status), $(optional note)"
wait_version 3 2
[[ $(kept) == "value 3 Dangerous" ]] || die "the topic keeps $(kept), not the scale's change"
events | tail -1 | jq -e '._msg | contains("field price went from decimal(12,2) to decimal(12,4)")' >/dev/null ||
  die "the scale's event says: $(events | tail -1)"
check_alerts "$customer" "" CustomSourceSchemaChangeBreaking 18 "$topic"
(($(date +%s) - dangerous <= 180)) || die "the alert fired $(($(date +%s) - dangerous)) seconds after the change, not within 3 minutes"

log "A renamed field is dangerous"
register_order "$(decimal 4), $(optional state), $(optional note)"
wait_version 4 3
[[ $(kept) == "value 3 Dangerous, value 4 Dangerous" ]] || die "the topic keeps $(kept)"
events | tail -1 | jq -e '._msg | contains("field status looks renamed to state")' >/dev/null ||
  die "the rename's event says: $(events | tail -1)"

log "Acknowledged once, as the console does, the changes stay kept, and no longer alert"
acknowledged() { topic_history | jq -r '[.status.schemaChanges[] | .acknowledgedBy == "user_e2e"] | all'; }
annotation() { topic_history | jq -r '.metadata.annotations["changeport.io/schema-changes-acknowledged"] // ""'; }
acknowledgements=$(topic_history | jq -c --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" '[.status.schemaChanges[] | {part, version, by: "user_e2e", at: $at}]')
# A status write in between conflicts, as for the console, which tries again.
for attempt in 1 2 3; do
  kubectl -n "$namespace" patch topicschemas "$name" --as "$console" --type merge -p "$(jq -cn \
    --arg rv "$(topic_history | jq -r .metadata.resourceVersion)" --arg value "$acknowledgements" \
    '{metadata: {resourceVersion: $rv, annotations: {"changeport.io/schema-changes-acknowledged": $value}}}')" >/dev/null && break
  ((attempt < 3)) || die "the acknowledgements conflicted with the topic's history three times"
done
for _ in $(seq 60); do
  [[ $(acknowledged) == true && -z $(annotation) ]] && break
  sleep 2
done
[[ $(acknowledged) == true && -z $(annotation) ]] || die "the acknowledgements are not in the status after 2 minutes: $(topic_history | jq -c .status.schemaChanges)"
[[ $(kept) == "value 3 Dangerous, value 4 Dangerous" ]] || die "the topic keeps $(kept) once acknowledged"
check_alerts "$customer" "" "" 18 "$topic"

log "A provisioner restart repeats no change"
kubectl -n changeport rollout restart deployment/changeport-provisioner >/dev/null
kubectl -n changeport rollout status deployment/changeport-provisioner --timeout=5m >/dev/null
# The next version shows that the new provisioner has looked.
register_order "$(decimal 4), $(optional state), $(optional note), $(optional gift)"
wait_version 5 4
[[ $(kept) == "value 3 Dangerous, value 4 Dangerous" && $(acknowledged) == true ]] || die "the topic keeps $(topic_history | jq -c .status.schemaChanges) after a restart"

log "The history stays while a source writes the topic, and goes with the last"
uid=$(topic_history | jq -r .metadata.uid)
kubectl -n "$namespace" delete customsource "$shop" --timeout=3m >/dev/null
sleep 5
[[ $(topic_history | jq -r .metadata.uid) == "$uid" ]] || die "the topic's history went with source $shop, while $returns writes the topic"
for subject in "$topic-value" "$topic-key"; do
  registry "/subjects/$subject" -X DELETE >/dev/null || die "could not delete $subject"
  registry "/subjects/$subject?permanent=true" -X DELETE >/dev/null || die "could not delete $subject for good"
done
kubectl -n "$namespace" delete customsource "$returns" --timeout=3m >/dev/null
for _ in $(seq 30); do
  [[ -z $(history_name) ]] && break
  sleep 2
done
[[ -z $(history_name) ]] || die "the topic's history is still there a minute after its last source went"
log "Schema change test of custom sources passed: topic $topic's changes were on the timeline, kept and alerted once for both sources until acknowledged, and went with the last source"
