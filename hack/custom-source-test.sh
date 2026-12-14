#!/usr/bin/env bash
# Tests custom sources end to end on kind (docs/custom-sources.md), driving
# CustomSources with kubectl as the console will: two sources bring up the
# registry and its gateway without Kafka Connect; each gets a Kafka user
# that writes only its topics, which the customer's own user may read but
# not write; a topic's values are held fully compatible from before their
# first version; a compacted topic and one whose key has two versions don't
# join, and the status says why; rotating a source's password stops its
# running producer within a minute while the other source's keeps writing,
# and the new password from a fresh client.properties works; deleting a
# source stops its credentials within a minute, keeps the customer's user
# from writing the topic the other source still writes, and leaves the
# topics and their schemas.
# Usage: hack/custom-source-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
run=$RANDOM
shop="shop-$run"
pos="pos-$run"
orders="orders-$run"
payments="payments-$run"
compacted="compacted-$run"
keyed="keyed-$run"
other="other-$run"
work=$(mktemp -d)

ensure_kubectl
field() { kubectl -n "$namespace" get customsource "$1" -o jsonpath="{$2}" 2>/dev/null; }
ready_message() { field "$1" '.status.conditions[?(@.type=="Ready")].message'; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Calls the registry gateway as the customer's own user, as a client outside
# the cluster does.
gateway() {
  docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" -s -m 10 --cacert /config/ca.crt \
    -u "$admin_user:$admin_password" -H 'Content-Type: application/vnd.schemaregistry.v1+json' -w ' %{http_code}' "https://$REGISTRY_HOST$1" "${@:2}"
}
schema() { jq -nc --arg s "$1" '{schema: $s}'; }
# Waits until a source's Ready condition has a reason, within 3 minutes.
wait_reason() {
  local reason
  for _ in $(seq 90); do
    reason=$(field "$1" '.status.conditions[?(@.type=="Ready")].reason')
    [[ $reason == "$2" ]] && return
    sleep 2
  done
  die "source $1's Ready reason is \"$reason\", not $2: $(ready_message "$1")"
}
# Writes the client.properties of a source's user, with its password now.
source_properties() {
  local password
  password=$(kubectl -n "$namespace" get secret "source-$1" -o jsonpath='{.data.password}' | base64 -d)
  [[ -n $password ]] || die "source $1's user has no password"
  sed -E "s/username=\"[^\"]+\" password=\"[^\"]+\"/username=\"source-$1\" password=\"$password\"/" "$work/client.properties" >"$work/$2"
  grep -q "username=\"source-$1\"" "$work/$2" || die "could not write source $1's client.properties"
}
# Writes one message to a topic with a client.properties, and prints what
# the producer said.
produce() {
  printf 'k:%s\n' "$run" | docker run -i "${KAFKA_CLIENT[@]}" --entrypoint /opt/kafka/bin/kafka-console-producer.sh "$KAFKA_IMAGE" \
    --bootstrap-server "$bootstrap" --producer.config "/config/$1" --topic "$2" \
    --property parse.key=true --property key.separator=: --producer-property max.block.ms=15000 --request-required-acks all 2>&1
}
writes() {
  local output
  output=$(produce "$1" "$2") || die "$1 could not write $2: $output"
  if grep -qiE "exception|error" <<<"$output"; then die "$1 could not write $2: $output"; fi
}
refused_writing() {
  local output
  output=$(produce "$1" "$2" || true)
  grep -qE "TopicAuthorization|Not authorized" <<<"$output" || die "$1 wrote $2, want it refused: $output"
}
# Reports whether a client.properties still logs in.
logs_in() { kafka kafka-topics.sh --command-config "/config/$1" --list >/dev/null 2>&1; }
# Starts a producer in the background that writes 5 messages a second for 10
# minutes, logging to its container.
start_producer() {
  local args=() arg
  for arg in "${KAFKA_CLIENT[@]}"; do [[ $arg == --rm ]] || args+=("$arg"); done
  docker run -d --name "$1" "${args[@]}" --entrypoint /opt/kafka/bin/kafka-producer-perf-test.sh "$KAFKA_IMAGE" \
    --topic "$3" --num-records 3000 --record-size 100 --throughput 5 --producer.config "/config/$2" \
    --producer-props "bootstrap.servers=$bootstrap" delivery.timeout.ms=20000 request.timeout.ms=10000 >/dev/null
}
producer_failed() { docker logs "$1" 2>&1 | grep -qE "SaslAuthenticationException|Authentication failed"; }
# Deletes the test's subjects, and prints those the registry still lists.
# They go while a source keeps the registry up: deleting the last source
# removes the registry, whose subjects would stay.
delete_test_subjects() {
  local subject listed
  for subject in "$payments-value" "$keyed-key"; do
    gateway "/subjects/$subject" -X DELETE >/dev/null 2>&1 || true
    gateway "/subjects/$subject?permanent=true" -X DELETE >/dev/null 2>&1 || true
  done
  listed=$(gateway /subjects)
  [[ $listed == *" 200" ]] || { echo "(the registry's list of subjects: $listed)"; return; }
  jq -r '.[]' <<<"${listed% 200}" | grep -E -- "-$run-(key|value)$" || true
}
cleanup() {
  docker rm -f "$shop-producer" "$pos-producer" >/dev/null 2>&1 || true
  [[ -z ${REGISTRY_HOST:-} ]] || delete_test_subjects >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete customsource "$shop" "$pos" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  for topic in "$orders" "$payments" "$compacted" "$keyed" "$other"; do
    for _ in $(seq 20); do
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  done
  rm -rf "$work"
}
trap cleanup EXIT
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")
admin_user=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$work/client.properties")
admin_password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$work/client.properties")
postgres_sources=$(kubectl -n "$namespace" get postgressources -o name | wc -l | tr -d ' ')

log "Custom source test for customer $customer: topics $orders, $payments, $compacted, $keyed and $other"
kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$orders" --partitions 3 >/dev/null
for topic in "$payments" "$keyed" "$other"; do
  kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$topic" --partitions 1 >/dev/null
done
kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$compacted" --partitions 1 --config cleanup.policy=compact >/dev/null
# What the customer wrote before the source joins is not the source's.
for _ in 1 2 3; do writes client.properties "$orders"; done

log "Source $pos brings up the registry and its gateway"
kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $pos, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$orders]}
SOURCE
wait_reason "$pos" Ready
kubectl -n "$namespace" rollout status deploy/changeport-registry --timeout=5m >/dev/null
kubectl -n "$namespace" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
if [[ $postgres_sources == 0 ]]; then
  if kubectl -n "$namespace" get kafkaconnect changeport-connect >/dev/null 2>&1; then
    die "Kafka Connect runs for custom sources alone"
  fi
else
  log "Customer $customer has Postgres sources: not checking that Kafka Connect stays away"
fi
prepare_registry_client "$customer" "$work"
# A key with two versions, as a producer that changed its key left it.
key1='{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}'
key2='{"type":"record","name":"Key","fields":[{"name":"id","type":"string"}]}'
for key in "$key1" "$key2"; do
  [[ $(gateway "/subjects/$keyed-key/versions" -X POST -d "$(schema "$key")") == *" 200" ]] || die "could not register a key of $keyed"
done

log "Source $shop: the compacted topic and the one with two keys don't join"
kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $shop, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$orders, $payments, $compacted, $keyed]}
SOURCE
wait_reason "$shop" TopicRefused
message=$(ready_message "$shop")
[[ $message == *"Topic $compacted is compacted"* && $message == *"The key of topic $keyed has 2 schema versions"* ]] ||
  die "source $shop's refusal says \"$message\", want the compacted topic and the two keys"
[[ $(field "$shop" '.status.topics[*].name') == "$orders $payments" ]] || die "source $shop's joined topics are $(field "$shop" '.status.topics[*].name')"
# Each partition joined where it ended: orders has the customer's 3 messages.
joined=$(field "$shop" ".status.topics[?(@.name==\"$orders\")].joinedAt[*].offset")
[[ $(tr ' ' '+' <<<"$joined" | bc) == 3 ]] || die "topic $orders joined at offsets $joined, want 3 messages in all"
kubectl -n "$namespace" patch customsource "$shop" --type merge -p "{\"spec\":{\"topics\":[\"$orders\",\"$payments\"]}}" >/dev/null
wait_reason "$shop" Ready
[[ $(field "$shop" .status.phase) == Ready && $(field "$shop" .status.user) == "source-$shop" ]] || die "source $shop is $(field "$shop" .status.phase)"

log "The values of $payments are fully compatible from before their first version"
[[ $(gateway "/config/$payments-value") == *FULL_TRANSITIVE*" 200" ]] || die "$payments-value's compatibility: $(gateway "/config/$payments-value")"
v1='{"type":"record","name":"Payment","fields":[{"name":"id","type":"long"}]}'
v2='{"type":"record","name":"Payment","fields":[{"name":"id","type":"long"},{"name":"note","type":"string","default":""}]}'
breaking='{"type":"record","name":"Payment","fields":[{"name":"id","type":"long"},{"name":"qty","type":"int"}]}'
for version in "$v1" "$v2"; do
  [[ $(gateway "/subjects/$payments-value/versions" -X POST -d "$(schema "$version")") == *" 200" ]] || die "a compatible version of $payments-value was refused"
done
[[ $(gateway "/subjects/$payments-value/versions" -X POST -d "$(schema "$breaking")") == *" 409" ]] || die "a breaking version of $payments-value was registered"

log "The sources write their topics, and only they"
source_properties "$shop" shop.properties
source_properties "$pos" pos.properties
writes shop.properties "$orders"
writes shop.properties "$payments"
writes pos.properties "$orders"
refused_writing shop.properties "$other"
refused_writing pos.properties "$payments"
refused_writing client.properties "$orders"
refused_writing client.properties "$payments"
read=$(kafka kafka-console-consumer.sh --consumer.config /config/client.properties --topic "$orders" --from-beginning --max-messages 5 --timeout-ms 30000 2>/dev/null | wc -l)
[[ $read -ge 5 ]] || die "the customer's user read $read messages of $orders, want 5"
# Each source's writes have a series of their own on the brokers it wrote to.
metrics=""
for broker in $(kubectl -n "$namespace" get pods -l "strimzi.io/cluster=$customer,strimzi.io/broker-role=true" -o name); do
  metrics+=$(kubectl get --raw "/api/v1/namespaces/$namespace/pods/${broker#pod/}:9404/proxy/metrics")$'\n'
done
grep -q "kafka_server_produce_byte_rate{.*user=\"source-$shop\"" <<<"$metrics" || die "no broker reports a produce rate of user source-$shop"

log "Rotating $shop's password while both sources write"
start_producer "$shop-producer" shop.properties "$payments"
start_producer "$pos-producer" pos.properties "$orders"
sleep 10
cp "$work/shop.properties" "$work/shop-old.properties"
logs_in shop-old.properties || die "source $shop's password doesn't log in before it rotates"
kubectl -n "$namespace" annotate customsource "$shop" --overwrite "changeport.io/rotate-password=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
for _ in $(seq 60); do
  [[ -n $(field "$shop" .status.passwordRotatedAt) ]] && break
  sleep 2
done
[[ -n $(field "$shop" .status.passwordRotatedAt) ]] || die "source $shop's password was not rotated: $(ready_message "$shop")"
wait_reason "$shop" Ready
for _ in $(seq 45); do
  producer_failed "$shop-producer" && break
  sleep 2
done
producer_failed "$shop-producer" || die "source $shop's producer kept writing with the old password: $(docker logs --tail 5 "$shop-producer" 2>&1)"
if producer_failed "$pos-producer" || [[ $(docker inspect -f '{{.State.Running}}' "$pos-producer") != true ]]; then
  die "source $pos's producer stopped while $shop's password rotated: $(docker logs --tail 5 "$pos-producer" 2>&1)"
fi
if logs_in shop-old.properties; then die "the old password of $shop still logs in"; fi
source_properties "$shop" shop.properties
writes shop.properties "$payments"

log "Deleting $shop: its credentials stop, $pos still keeps $orders, and the topics and schemas stay"
logs_in shop.properties || die "source $shop's new password doesn't log in"
kubectl -n "$namespace" delete customsource "$shop" --timeout=3m >/dev/null
for _ in $(seq 30); do
  logs_in shop.properties || break
  sleep 2
done
if logs_in shop.properties; then die "source $shop's credentials still log in a minute after it went"; fi
# Once admin may write the topic only the deleted source wrote, its rights
# have changed, and still keep it from the topic the other source writes.
for _ in $(seq 30); do
  [[ $(produce client.properties "$payments") != *Authoriz* ]] && break
  sleep 2
done
writes client.properties "$payments"
refused_writing client.properties "$orders"
writes pos.properties "$orders"
kafka kafka-topics.sh --command-config /config/client.properties --describe --topic "$payments" >/dev/null || die "topic $payments went with its source"
[[ $(gateway "/subjects/$payments-value/versions") == "[1,2] 200" ]] || die "the schemas of $payments: $(gateway "/subjects/$payments-value/versions")"
[[ $(gateway "/config/$payments-value") == *FULL_TRANSITIVE*" 200" ]] || die "the rules of $payments-value went with its source"
left=$(delete_test_subjects)
[[ -z $left ]] || die "the registry keeps the test's subjects: $left"

log "Custom source test passed: sources $pos and $shop wrote only their topics, their rules held, rotating and deleting stopped the old credentials within a minute"
