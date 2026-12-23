#!/usr/bin/env bash
# Tests that the transactions controller ends a hanging transaction on Kafka
# Connect's offsets topic (docs/cdc.md, Hanging transactions), end to end on
# kind: a transaction that its coordinator never heard of hangs on a
# partition of the offsets topic, as one does when a broker loses its marker,
# and the Connect worker restarts. The worker cannot start, as it reads the
# offsets topic to the end first, so a row added meanwhile does not reach
# Kafka; within 4 minutes the controller aborts the transaction, the row
# reaches Kafka, and the timeline says what the controller did.
# Usage: hack/hanging-transaction-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
source_name="hang-$RANDOM"
id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
table="hang_$id"
topic="$source_name.public.$table"
user="hang-test-$id"
# Named like Kafka Connect's producers, but not like a task's, which would
# name a source.
transactional_id="changeport.connect-hang-test-$id-producer"
offsets=changeport.connect.offsets
work=$(mktemp -d)

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$id" "$@"; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Prints the offset at the end of the source's topic.
topic_end() {
  kafka kafka-get-offsets.sh --command-config /config/client.properties --topic "$topic" 2>/dev/null | awk -F: '{ sum += $3 } END { print sum + 0 }'
}
# Prints the transactions open on partition 0 of the offsets topic, as the
# test's user describes its producers: one line each, with the producer's
# ID and the offset it is open from, which is None for a producer without.
open_on_offsets() {
  kafka kafka-transactions.sh --command-config /config/test-user.properties describe-producers --topic "$offsets" --partition 0 2>/dev/null |
    awk 'NR > 1 && $6 ~ /^[0-9]+$/ { print $1, $6 }'
}
# Prints the timeline's transaction.ended events of the test's producer.
events() {
  local query
  query=$(jq -rn --arg tenant "$customer" --arg id "$transactional_id" '"tenant:\($tenant | @json) kind:\"transaction.ended\" \($id | @json)" | @uri')
  kubectl get --raw "/api/v1/namespaces/metrics/services/victoria-logs:http/proxy/select/logsql/query?query=$query"
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  (($? == 0)) || keep_source_diagnostics "$namespace" "$source_name"
  kubectl -n "$namespace" delete kafkauser "$user" --ignore-not-found >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "public.$table" | pg >/dev/null 2>&1 || true
  pg -c "DROP TABLE IF EXISTS $table" >/dev/null 2>&1 || true
  for _ in $(seq 20); do
    kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
    sleep 3
  done
  rm -rf "$work"
}
trap cleanup EXIT
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")

log "Hanging transaction test for customer $customer: source $source_name streams"
pg -c "CREATE TABLE $table (id bigint PRIMARY KEY)" -c "INSERT INTO $table VALUES (1)" >/dev/null
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "public.$table" | pg
create_source_as_console "$namespace" "$source_name" "$id" "$password" "public.$table" 3600000
wait_source_streaming "$namespace" "$source_name"

# A user of the test's own that may write the offsets topic as a producer
# Kafka Connect's could be, and turn off the brokers' check that a
# transactional write's partition is in its transaction.
kubectl apply -f - >/dev/null <<USER
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: $user
  namespace: $namespace
  labels:
    strimzi.io/cluster: $customer
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
      - resource: {type: topic, name: $offsets, patternType: literal}
        operations: [Describe, Read, Write]
      - resource: {type: transactionalId, name: $transactional_id, patternType: literal}
        operations: [Describe, Write]
      - resource: {type: cluster}
        operations: [Describe, DescribeConfigs, AlterConfigs]
USER
kubectl -n "$namespace" wait --for=condition=Ready "kafkauser/$user" --timeout=2m >/dev/null
user_password=$(kubectl -n "$namespace" get secret "$user" -o jsonpath='{.data.password}' | base64 -d)
sed -e "s/username=\"admin\" password=\"[^\"]*\"/username=\"$user\" password=\"$user_password\"/" "$work/client.properties" >"$work/test-user.properties"
grep -q "username=\"$user\"" "$work/test-user.properties" || die "client.properties names no admin user to replace"
sed -n '/BEGIN CERTIFICATE/,/END CERTIFICATE/p' "$work/client.properties" |
  sed -E 's/^ssl\.truststore\.certificates=//; s/^ +//; s/ \\$//' >"$work/ca.crt"
GOOS=linux GOARCH=$(docker version -f '{{.Server.Arch}}') CGO_ENABLED=0 go build -o "$work/hangtxn" ./cmd/hangtxn

log "A transaction hangs on the offsets topic, and the Connect worker restarts"
docker run "${KAFKA_CLIENT[@]}" --entrypoint /config/hangtxn "$KAFKA_IMAGE" -bootstrap "$bootstrap" -ca /config/ca.crt \
  -user "$user" -password "$user_password" -topic "$offsets" -transactional-id "$transactional_id"
hung_at=$(date +%s)
[[ -n $(open_on_offsets) ]] || die "no transaction is open on partition 0 of $offsets"
before=$(topic_end)
# The old worker is not held up by the transaction, which is not its own:
# the row waits until it is gone.
kubectl -n "$namespace" delete pod changeport-connect-connect-0 --timeout=2m >/dev/null
pg -c "INSERT INTO $table VALUES (2)" >/dev/null

# The controller ends no transaction until it has outlasted its 10 seconds
# and the coordinator's minute: the worker waits meanwhile.
wait=$((hung_at + 45 - $(date +%s)))
((wait <= 0)) || sleep "$wait"
[[ -n $(open_on_offsets) ]] || die "the transaction on $offsets ended within 45 seconds"
[[ $(topic_end) -eq $before ]] || die "the source's row reached Kafka while a transaction hung on the offsets topic"

log "The controller aborts it, and the source streams again"
until [[ $(topic_end) -gt $before ]]; do
  (($(date +%s) < hung_at + 240)) || die "the source's row does not reach Kafka 4 minutes after the transaction hung: $(open_on_offsets)"
  sleep 3
done
[[ -z $(open_on_offsets) ]] || die "transactions are still open on partition 0 of $offsets: $(open_on_offsets)"
for _ in $(seq 10); do
  [[ -n $(events) ]] && break
  sleep 2
done
events | grep "Changeport aborted it" >/dev/null || die "the timeline does not say the controller aborted the transaction:"$'\n'"$(events)"
log "Hanging transaction test passed: the controller ended the transaction $(($(date +%s) - hung_at)) seconds after it hung, and the source streamed again"
