#!/usr/bin/env bash
# Tests a Postgres CDC source end to end on kind (docs/cdc.md), against the
# Postgres that stands in for a customer's database (deploy/base/source-postgres):
# it runs the setup SQL the console generates as the customer would, writes
# the password Secret and the PostgresSource as the console does, and waits
# for the source to copy its tables' existing rows and stream. Inserts,
# updates and deletes then reach the tables' topics, deletes with a
# tombstone, and a Confluent client decodes them through the registry
# gateway, which refuses changes to the source's schemas, paths it doesn't
# serve and wrong credentials; a stopped source keeps its slot and catches up once it runs
# again; an added table's rows arrive, and only its; a NaN in a key or a
# column that may not be null stops nothing; nor does a large value that
# Postgres does not send again, which a copy does not lose either; a removed table stops
# streaming and keeps its topic; and deleting the source drops its slot and
# its credentials.
# Usage: hack/cdc-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
source_name="shop-$RANDOM"
id=$(random_string a-z0-9 6)
# A topic named as a Kafka Connect of the customer's own would name it.
own="connect-configs-$id"
password=$(random_string A-Za-z0-9 32)
slot="changeport_${source_name//-/_}_$id"
tables=public.customers,public.orders
# A partitioned table of the test's own, keyed by a date as partitioned
# tables usually are, which the test adds to the source.
invoices="invoices_$id"
# A table of the test's own with numbers that Kafka's decimals cannot hold.
readings="readings_$id"
# A table of the test's own with values that Postgres keeps apart from the row.
documents="documents_$id"
# Another, whose columns change while it is copied.
drafts="drafts_$id"
# Every table the source has at some point, for cleaning up.
all_tables="public.customers,public.orders,public.$invoices,public.$readings,public.$documents,public.$drafts"
marker="cdc-$RANDOM"
work=$(mktemp -d)

ensure_kubectl
pull_images "$PYTHON_IMAGE"
# Runs SQL on the stand-in database as its owner, as the customer runs ours.
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$id" "$@"; }
source_field() { kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath="{$1}" 2>/dev/null; }
# Waits until the source reaches a phase: within 10 minutes, as a snapshot
# signal that Debezium lost with its failed task is asked for again only five
# minutes after it was first (docs/cdc.md).
wait_phase() {
  local phase
  for _ in $(seq 150); do
    phase=$(source_field .status.phase)
    [[ $phase == "$1" ]] && return
    sleep 4
  done
  die "source $source_name is in phase \"$phase\", not $1, after 10 minutes: $(source_field '.status.conditions[?(@.type=="Ready")].message')"
}
# Waits until the source is stopped: the phase says so as soon as it is
# asked to stop, the reason only once its connector has, and with it let go
# of the slot.
wait_stopped() {
  local reason
  wait_phase Stopped
  for _ in $(seq 150); do
    reason=$(source_field '.status.conditions[?(@.type=="Ready")].reason')
    [[ $reason == Stopped ]] && return
    sleep 4
  done
  kubectl -n "$namespace" get kafkaconnector "$source_name-$id" -o jsonpath='{.status}' >&2 || true
  echo >&2
  kubectl -n strimzi get pods -l name=strimzi-cluster-operator \
    -o jsonpath='{range .items[*]}{.metadata.name} restarted {.status.containerStatuses[0].restartCount} times{"\n"}{end}' >&2 || true
  die "source $source_name is still stopping after 10 minutes: $(source_field '.status.conditions[?(@.type=="Ready")].message')"
}
slot_active() { pg -c "SELECT active FROM pg_replication_slots WHERE slot_name = '$slot'"; }

# Calls the schema registry's Confluent-compatible API from the Connect worker.
registry() {
  kubectl -n "$namespace" exec changeport-connect-connect-0 -- curl -sf "http://changeport-registry:8080/apis/ccompat/v7$1" "${@:2}" 2>/dev/null
}
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Deletes topics of a deleted source as the customer, waiting a little for
# the customer's user to lose the source's deny rule.
delete_source_topics() {
  local topic
  for topic in "$@"; do
    for _ in $(seq 20); do
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  done
}
cleanup() {
  # A failure keeps what the source said before it goes.
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  (($? == 0)) || keep_source_diagnostics "$namespace" "$source_name"
  # The writers beside the copy, which hold a transaction open.
  pg -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query ~ '^DO .*(documents|drafts)_${id}_copied' AND pid <> pg_backend_pid()" >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "$all_tables" | pg >/dev/null 2>&1 || true
  pg -c "DROP TABLE IF EXISTS $invoices, $readings, $documents, ${documents}_copied, $drafts, ${drafts}_copied; DROP TYPE IF EXISTS mood_$id; DROP DOMAIN IF EXISTS scores_$id" >/dev/null 2>&1 || true
  pg -c "DELETE FROM customers WHERE id >= 910001" >/dev/null 2>&1 || true
  kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$own" >/dev/null 2>&1 || true
  # The source's topics stay, as the customer's, once it is gone: the
  # customer's user may delete them as soon as Strimzi lifts the source's
  # deny rule. Its signals, notifications and heartbeats go with it.
  delete_source_topics "$source_name.public.customers" "$source_name.public.orders" "$source_name.public.$invoices" "$source_name.public.$readings" "$source_name.public.$documents" "$source_name.public.$drafts"
  rm -rf "$work"
}
trap cleanup EXIT
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")

log "CDC test for customer $customer: setting up source $source_name in the stand-in database"
pg -c "CREATE TABLE $invoices (id bigint, issued_on date, total numeric(10, 2), PRIMARY KEY (id, issued_on)) PARTITION BY RANGE (issued_on);
  CREATE TABLE ${invoices}_2026 PARTITION OF $invoices FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
  CREATE TABLE ${invoices}_2027 PARTITION OF $invoices FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');
  INSERT INTO $invoices SELECT g, date '2026-06-01' + (g % 400), g FROM generate_series(1, 2500) g"
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "$tables" | pg

log "Creating source $source_name as the console does"
# The console's service account, which the test changes and deletes the
# source as, too.
console="system:serviceaccount:changeport:changeport-console"
create_source_as_console "$namespace" "$source_name" "$id" "$password" "$tables" 3600000
wait_phase Streaming
log "The tables' existing rows arrived first"
customers_rows=$(pg -c "SELECT count(*) FROM customers")
orders_rows=$(pg -c "SELECT count(*) FROM orders")
if [[ $(source_field '.status.tables[?(@.name=="customers")].rowsCopied') != "$customers_rows" ||
  $(source_field '.status.tables[?(@.name=="orders")].rowsCopied') != "$orders_rows" ||
  $(source_field '.status.tables[*].snapshot') != "Done Done" ]]; then
  kubectl -n "$namespace" logs changeport-connect-connect-0 2>&1 | grep -F "$source_name" |
    grep -iE "incremental|chunk|snapshot|signal|task|restart" | grep -v "Context is null" | tail -60 >&2 || true
  die "the snapshot's status is $(source_field .status.tables), want $customers_rows customers and $orders_rows orders copied"
fi
if kubectl -n "$namespace" get secret "postgres-password-$source_name-1" >/dev/null 2>&1; then
  die "the console's password Secret is left after the handover"
fi
[[ $(slot_active) == t ]] || die "the source streams, but its slot $slot is not active"
check_alerts "$customer" "$source_name" ""
# The Kafka Connect worker's and the source controller's metrics reach
# VictoriaMetrics with the source's tenant and name.
for _ in $(seq 24); do
  connected=$(metrics_query "debezium_streaming_connected{tenant=\"$customer\", source=\"$source_name\"}")
  running=$(metrics_query "kafka_connect_task_status{tenant=\"$customer\", source=\"$source_name\", status=\"running\"}")
  [[ $connected == 1 && $running == 1 ]] && break
  sleep 5
done
[[ $connected == 1 && $running == 1 ]] || die "VictoriaMetrics has no Debezium or Connect metrics of source $source_name: connected '$connected', task running '$running'"

# Prints the topic's committed messages as key|value, a null value for a
# tombstone, with the bytes of Avro as they are. It reads the one partition
# directly, which leaves no consumer group behind.
messages() {
  kafka kafka-console-consumer.sh --command-config /config/client.properties --topic "$1" --partition 0 --offset earliest \
    --isolation-level read_committed --timeout-ms 15000 --formatter-property print.key=true --formatter-property key.separator='|' 2>/dev/null |
    LC_ALL=C tr -d '\000' || true
}
# Prints how many committed messages the topic has. Its offsets would count
# the markers of the connector's transactions too, and Avro's bytes may hold
# newlines, so it takes the count the console consumer reports.
message_count() {
  kafka kafka-console-consumer.sh --command-config /config/client.properties --topic "$1" --partition 0 --offset earliest \
    --isolation-level read_committed --timeout-ms 15000 2>&1 >/dev/null | sed -n 's/^Processed a total of \([0-9]*\) messages$/\1/p'
}
# A read-only snapshot reads a chunk again while transactions commit during
# it, so a row may arrive twice: at least once.
customers_snapshot=$(message_count "$source_name.public.customers")
orders_snapshot=$(message_count "$source_name.public.orders")
[[ $customers_snapshot -ge $customers_rows && $orders_snapshot -ge $orders_rows ]] ||
  die "the topics hold $customers_snapshot customers and $orders_snapshot orders, want each table's rows at least once"
# Waits until the topic has a message containing text. Avro's bytes are no
# text, so grep reads them in the C locale.
wait_message() {
  local seen
  for _ in $(seq 20); do
    seen=$(messages "$1")
    LC_ALL=C grep -qF -- "$2" <<<"$seen" && return
    sleep 3
  done
  die "topic $1 has no message with \"$2\":"$'\n'"$(LC_ALL=C tr -cd '[:print:]\n' <<<"$seen")"
}

log "Inserts, updates and deletes reach the tables' topics"
pg -c "INSERT INTO customers (id, name, email) VALUES (900001, '$marker-inserted', '$marker@example.com')"
pg -c "UPDATE customers SET name = '$marker-updated' WHERE id = 900001"
pg -c "INSERT INTO orders (id, customer_id, amount) VALUES (900001, 900001, 42.50)"
pg -c "DELETE FROM orders WHERE id = 900001"
pg -c "DELETE FROM customers WHERE id = 900001"
customers_topic="$source_name.public.customers"
wait_message "$customers_topic" "$marker-updated"
seen=$(messages "$customers_topic")
LC_ALL=C grep -qF "$marker-inserted" <<<"$seen" || die "the insert is missing from $customers_topic"
# The delete's event, then its tombstone: a key with a null value.
LC_ALL=C grep -q '|null$' <<<"$seen" || die "$customers_topic has no tombstone for the deleted row"
count=$(message_count "$customers_topic")
[[ $count == $((customers_snapshot + 4)) ]] || die "$customers_topic has $count messages, want the snapshot's, then the insert, the update, the delete and its tombstone"
count=$(message_count "$source_name.public.orders")
[[ $count == $((orders_snapshot + 3)) ]] || die "$source_name.public.orders has $count messages, want the snapshot's, then the insert, the delete and its tombstone"
partitions=$(kafka kafka-topics.sh --command-config /config/client.properties --describe --topic "$customers_topic" 2>/dev/null | sed -n 1p)
if ! grep -q "PartitionCount: 1" <<<"$partitions" || ! grep -q "retention.ms=3600000" <<<"$partitions"; then
  die "$customers_topic is not one partition with the source's retention: $partitions"
fi

# The connector writes each poll's changes and their offsets in one
# transaction (docs/cdc.md), so a worker killed mid-stream neither repeats
# a change nor skips one. At least once, it would repeat those since its
# last offset commit.
log "A Connect worker killed while changes stream repeats and skips none: each arrives exactly once"
crash_rows=200 crash_first=910001
customers_before=$(message_count "$customers_topic")
for row in $(seq "$crash_first" $((crash_first + crash_rows - 1))); do
  echo "INSERT INTO customers (id, name, email) VALUES ($row, '$marker-crash-$row', '$marker-$row@example.com'); SELECT pg_sleep(0.05);"
done | pg >/dev/null &
inserts=$!
sleep 4
kubectl -n "$namespace" delete pod changeport-connect-connect-0 --grace-period=0 --force >/dev/null 2>&1 || {
  kill "$inserts" 2>/dev/null || true
  die "could not kill the Connect worker's pod changeport-connect-connect-0"
}
wait "$inserts" || die "the inserts into customers failed"
want=$((customers_before + crash_rows))
for _ in $(seq 60); do
  count=$(message_count "$customers_topic")
  [[ $count -ge $want ]] && break
  sleep 5
done
# A repeat would come with the restarted task's first poll, so it waits a
# little longer before it counts again.
sleep 20
count=$(message_count "$customers_topic")
[[ $count == "$want" ]] ||
  die "$customers_topic has $count messages after the worker was killed, want $want: the snapshot's and the changes before, and each of the $crash_rows inserts once"
pg -c "DELETE FROM customers WHERE id >= $crash_first"

# The customer's credentials, as their own applications and Kafka's tools
# use them, read a source's topics, but change neither them nor anything of
# the platform's: Kafka Connect's topics and group, and the sources'
# signals. The customer's own names, such as those of a Connect of theirs,
# stay theirs.
log "The customer's own client reads the source's topics, and cannot change them nor touch the platform's"
# Runs a Kafka tool as the customer, and fails unless Kafka refuses it.
refused() {
  local output
  output=$(kafka "$@" 2>&1 || true)
  grep -qE "AuthorizationException|Not authorized|not authorized" <<<"$output" ||
    die "the customer's user may $*:"$'\n'"$(tail -5 <<<"$output")"
}
refused kafka-producer-perf-test.sh --producer.config /config/client.properties \
  --topic "$customers_topic" --num-records 1 --record-size 10 --throughput -1
refused kafka-topics.sh --command-config /config/client.properties --delete --topic "$customers_topic"
refused kafka-configs.sh --command-config /config/client.properties --alter --entity-type topics --entity-name "$customers_topic" \
  --add-config retention.ms=60000
refused kafka-console-consumer.sh --command-config /config/client.properties --topic changeport.connect.offsets \
  --partition 0 --offset earliest --timeout-ms 10000
# The platform's topics are hidden from the customer, so Kafka's tools,
# which look a topic up first, find none to delete; Kafka would refuse it
# anyway.
output=$(kafka kafka-topics.sh --command-config /config/client.properties --delete --topic changeport.connect.offsets 2>&1 || true)
grep -qE "AuthorizationException|does not exist" <<<"$output" ||
  die "the customer's user may delete changeport.connect.offsets:"$'\n'"$(tail -5 <<<"$output")"
refused kafka-console-consumer.sh --command-config /config/client.properties --topic "$customers_topic" \
  --group changeport.connect --timeout-ms 10000
refused kafka-producer-perf-test.sh --producer.config /config/client.properties \
  --topic "changeport.cdc.signals.$source_name" --num-records 1 --record-size 10 --throughput -1
# Kafka's own topics, such as tiered storage's metadata, the customer sees
# but may not change.
refused kafka-topics.sh --command-config /config/client.properties --delete --topic __remote_log_metadata
listed=$(kafka kafka-topics.sh --command-config /config/client.properties --list 2>/dev/null) ||
  die "the customer's user cannot list its topics"
grep -qx "$customers_topic" <<<"$listed" || die "the customer's user does not see $customers_topic"
! grep -q '^changeport\.' <<<"$listed" || die "the customer's user sees the platform's topics"
kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$own" --partitions 1 >/dev/null ||
  die "the customer's user may not create $own, a name of their own"
kafka kafka-topics.sh --command-config /config/client.properties --delete --topic "$own" >/dev/null

log "A client decodes the messages through the registry gateway, with the customer's credentials"
prepare_registry_client "$customer" "$work"
cat >"$work/topics.py" <<'PYTHON'
# Reads topics as a customer's consumer would, decoding their Avro through the
# registry gateway.
import os, sys
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

registry_url, user, password = os.environ["REGISTRY"], os.environ["KAFKA_USERNAME"], os.environ["KAFKA_PASSWORD"]
# Every call has a timeout, so that a gateway that hangs fails the test.
registry = SchemaRegistryClient({"url": registry_url, "basic.auth.user.info": f"{user}:{password}", "ssl.ca.location": "/config/ca.crt", "timeout": 30})
deserialize = AvroDeserializer(registry)

# messages yields the key, value and headers of each message of a topic.
def messages(topic):
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "security.protocol": "SASL_SSL", "sasl.mechanisms": "SCRAM-SHA-512",
        "sasl.username": user, "sasl.password": password, "ssl.ca.location": "/config/ca.crt",
        "group.id": "cdc-test-unused", "enable.auto.commit": False,
        # The connector writes in transactions: the consumer reads committed
        # messages, librdkafka's default, and says when it reaches the last
        # stable offset, as the offsets count the transactions' markers too.
        "isolation.level": "read_committed", "enable.partition.eof": True,
    })
    consumer.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
    read = 0
    while True:
        message = consumer.poll(30)
        if message is None:
            sys.exit(f"read {read} messages of {topic}, then nothing for 30 seconds")
        if message.error() and message.error().code() == KafkaError._PARTITION_EOF:
            break
        if message.error():
            sys.exit(str(message.error()))
        read += 1
        key = deserialize(message.key(), SerializationContext(topic, MessageField.KEY))
        value = deserialize(message.value(), SerializationContext(topic, MessageField.VALUE)) if message.value() else None
        yield key, value, dict(message.headers() or [])
    consumer.close()
PYTHON
cat >"$work/decode.py" <<'PYTHON'
# Prints a topic's messages, then checks what the registry gateway refuses.
import json, os, sys, urllib.error, urllib.request, base64, ssl
from topics import messages, password, registry_url, user

topic = os.environ["TOPIC"]
for key, value, _ in messages(topic):
    print(json.dumps({"key": key, "value": value}, default=str))

# send returns the gateway's status and its error's message, if any.
def send(method, path, credentials):
    request = urllib.request.Request(registry_url + path, method=method)
    request.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    try:
        with urllib.request.urlopen(request, context=ssl.create_default_context(cafile="/config/ca.crt"), timeout=30) as response:
            return response.status, None
    except urllib.error.HTTPError as error:
        # The gateway's errors are JSON; the registry's own may not be.
        body = error.read()
        try:
            return error.code, json.loads(body).get("message")
        except (ValueError, AttributeError):
            return error.code, body[:80].decode(errors="replace")

def call(method, path, credentials):
    return send(method, path, credentials)[0]

subject = topic + "-value"
# The registry answers such paths with a bare 404 of its own; the gateway
# must refuse them itself, which its message shows. urllib sends a path's
# dot segments as they are.
unserved = "The registry does not serve this path."
checks = [
    ("deleting a source's subject", call("DELETE", f"/subjects/{subject}", f"{user}:{password}"), 403),
    ("changing its compatibility", call("PUT", f"/config/{subject}", f"{user}:{password}"), 403),
    ("reading it", call("GET", f"/subjects/{subject}/versions/latest", f"{user}:{password}"), 200),
    ("a dot segment", send("PUT", f"/x/../config/{subject}", f"{user}:{password}"), (400, unserved)),
    ("an escaped dot segment", send("GET", "/%2E%2E/registry/v3/groups", f"{user}:{password}"), (400, unserved)),
    ("the registry's own API", send("GET", "/registry/v3/groups", f"{user}:{password}"), (404, unserved)),
    ("a wrong password", call("GET", "/subjects", f"{user}:wrong"), 401),
]
# Each of the gateway's two replicas locks a client out after ten failures,
# whichever replica the load balancer sends each attempt to: of 25 wrong
# guesses, at most 20 are checked, and the rest refused.
guesses = [call("GET", "/subjects", f"{user}:wrong") for _ in range(25)]
checks.append(("wrong guesses checked of 25", sum(g == 401 for g in guesses) <= 20 and set(guesses) <= {401, 429}, True))
for name, got, want in checks:
    if got != want:
        sys.exit(f"{name}: the gateway answered {got}, want {want}")
print("GATEWAY CHECKS PASSED")
PYTHON
username=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$work/client.properties")
kafka_password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$work/client.properties")
# Runs a Python program of $work with the customer's credentials, for a topic
# and, if it asks for them, its table's number of rows.
python_client() {
  docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" \
    -e "REGISTRY=https://$REGISTRY_HOST" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=$username" -e "KAFKA_PASSWORD=$kafka_password" \
    -e "TOPIC=$2" -e "ROWS=${3:-}" "$PYTHON_IMAGE" sh -c \
    "pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON' && python /config/$1" 2>&1
}
decoded=$(python_client decode.py "$customers_topic") ||
  die "decoding through the registry gateway failed:"$'\n'"$decoded"
grep -q "GATEWAY CHECKS PASSED" <<<"$decoded" || die "the registry gateway's checks did not finish:"$'\n'"$decoded"
if ! grep -q "\"name\": \"$marker-updated\"" <<<"$decoded" || ! grep -q "\"value\": null" <<<"$decoded"; then
  die "the decoded messages lack the update or the tombstone:"$'\n'"$decoded"
fi

log "The slot's health is in the source's status"
# The controller reads the slot every minute once it exists.
for _ in $(seq 45); do
  [[ $(source_field .status.slot.active) == true ]] && break
  sleep 4
done
[[ $(source_field .status.slot.name) == "$slot" && $(source_field .status.slot.active) == true ]] ||
  die "the source's slot status is \"$(source_field .status.slot)\", not its active slot $slot"

log "A stopped source keeps its slot, and catches up once it runs again"
kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type merge -p '{"spec":{"state":"Stopped"}}' >/dev/null
wait_stopped
for _ in $(seq 30); do
  [[ $(slot_active) == f ]] && break
  sleep 2
done
[[ $(slot_active) == f ]] || die "the stopped source's slot $slot is still active, or gone: \"$(slot_active)\""
pg -c "INSERT INTO customers (id, name, email) VALUES (900002, '$marker-while-stopped', '$marker-2@example.com')"
kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type merge -p '{"spec":{"state":"Running"}}' >/dev/null
wait_phase Streaming
wait_message "$customers_topic" "$marker-while-stopped"
pg -c "DELETE FROM customers WHERE id = 900002"

# Waits until a table's snapshot is in a state.
# Waits for a table's copy. Its signal can get lost, and is sent again after five
# minutes (docs/cdc.md, Snapshots).
wait_snapshot() {
  local state
  for _ in $(seq 150); do
    state=$(source_field ".status.tables[?(@.name==\"$1\")].snapshot")
    [[ $state == "$2" ]] && return
    sleep 4
  done
  die "the snapshot of table $1 is \"$state\", not $2: $(source_field .status.conditions)"
}

log "An added table whose row-level security hides rows waits, rather than being copied without them"
wait_message "$customers_topic" "$marker-while-stopped"
customers_before=$(message_count "$customers_topic")
# The SQL as the console makes it for a table without row-level security,
# which the customer turned on since: the source's role reads one row in ten.
cdcsql -step add -tables "public.$invoices" | pg
pg -c "ALTER TABLE $invoices ENABLE ROW LEVEL SECURITY; CREATE POLICY tenth ON $invoices FOR SELECT USING (id % 10 = 0)"
kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type json \
  -p "[{\"op\":\"add\",\"path\":\"/spec/tables/-\",\"value\":{\"schema\":\"public\",\"name\":\"$invoices\"}}]" >/dev/null
policy=$(cdcsql -step add -tables "public.$invoices" -row-security "public.$invoices" | grep '^CREATE POLICY')
for _ in $(seq 60); do
  waiting=$(source_field ".status.tables[?(@.name==\"$invoices\")].message")
  [[ $waiting == *"Row-level security hides rows of public.$invoices"* ]] && break
  sleep 2
done
[[ $waiting == *"$policy"* ]] || die "the added table says \"$waiting\", want the policy it waits for: $policy"
[[ $(source_field ".status.tables[?(@.name==\"$invoices\")].snapshot") == Pending ]] || die "a table whose rows are hidden is copied"

log "Once the policy it asks for shows them, all of its existing rows arrive, and only its"
pg -c "$policy"
wait_snapshot "$invoices" Done
invoices_rows=$(pg -c "SELECT count(*) FROM $invoices")
[[ $(source_field ".status.tables[?(@.name==\"$invoices\")].rowsCopied") == "$invoices_rows" &&
  $(message_count "$source_name.public.$invoices") -ge $invoices_rows ]] ||
  die "$source_name.public.$invoices has $(message_count "$source_name.public.$invoices") messages, want the partitioned table's $invoices_rows rows"
[[ $(message_count "$customers_topic") == "$customers_before" ]] || die "adding a table copied customers again"
wait_phase Streaming

log "NaNs and infinities, which Kafka's decimals cannot hold, stop neither a table's copy nor the source"
pg -c "CREATE TABLE $readings (sensor numeric(12, 2), hour numeric, \"amount due?\" numeric NOT NULL DEFAULT 7, note text, PRIMARY KEY (sensor, hour));
  INSERT INTO $readings VALUES (0, 0, 1, '$marker-copied'), (1, 0, 'NaN', '$marker-copied-nan'), ('NaN', 0, 3, '$marker-copied-nan-key')"
cdcsql -step add -tables "public.$readings" | pg
kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type json \
  -p "[{\"op\":\"add\",\"path\":\"/spec/tables/-\",\"value\":{\"schema\":\"public\",\"name\":\"$readings\"}}]" >/dev/null
wait_snapshot "$readings" Done
wait_phase Streaming
pg -c "INSERT INTO $readings VALUES (3, 0, 'Infinity', '$marker-streamed-infinity')" -c "INSERT INTO $readings VALUES (4, '-Infinity', 4, '$marker-streamed-infinity-key')" \
  -c "INSERT INTO $readings VALUES (5, 0, 5, '$marker-after-the-infinities')"
wait_message "$source_name.public.$readings" "$marker-after-the-infinities"
seen=$(messages "$source_name.public.$readings")
# The row 0 is next to a NaN's, which must not pass for it.
for note in copied copied-nan streamed-infinity; do
  LC_ALL=C grep -qE "$marker-$note([^a-z-]|$)" <<<"$seen" || die "the row $note is missing from $source_name.public.$readings"
done
for note in copied-nan-key streamed-infinity-key; do
  ! LC_ALL=C grep -qF "$marker-$note" <<<"$seen" || die "the row $note, whose key cannot be written, is in $source_name.public.$readings"
done
for _ in $(seq 24); do
  left_out=$(metrics_query "count(changeport_source_unwritable_numeric_timestamp_seconds{tenant=\"$customer\", source=\"$source_name\", table=\"$readings\", column=~\"sensor|hour|amount due.*\"})")
  [[ $left_out == 3 ]] && break
  sleep 5
done
[[ $left_out == 3 ]] || die "VictoriaMetrics has '$left_out' columns of $readings with numbers left out, want sensor, hour and amount due?"
check_alerts "$customer" "$source_name" PostgresSourceNumbersLeftOut

log "Large values that an update leaves, which Postgres does not send again, stop nothing and are named, and a copy loses none"
# Each of these types as a column that may be null and one that may not, with
# values that Postgres keeps apart from the row, however small.
pg -c "CREATE TYPE mood_$id AS ENUM ('fine'); CREATE DOMAIN scores_$id AS float8[]"
large_types=(text json jsonb xml tsvector bytea varbit 'bit(4000)' numeric 'numeric(900,2)' path polygon numrange 'text[]' 'varchar(9)[]' 'json[]' 'uuid[]' 'bytea[]'
  'smallint[]' 'integer[]' 'bigint[]' 'real[]' 'float8[]' 'numeric[]' 'numeric(9,2)[]' 'boolean[]' 'date[]' 'time[]' 'timetz[]' 'timestamp[]' 'timestamptz[]'
  'inet[]' 'int4range[]' "mood_${id}[]" "scores_$id")
large_columns=(body) definitions=("body text") values=("'$marker-document-' || g || '-' || repeat('x', 400)")
for i in "${!large_types[@]}"; do
  type=${large_types[$i]}
  case $type in
  text) value="repeat('x', 400)" ;;
  json | jsonb) value="to_json(repeat('x', 400))::$type" ;;
  xml) value="('<a>' || repeat('x', 400) || '</a>')::xml" ;;
  tsvector) value="(SELECT string_agg('w' || n, ' ') FROM generate_series(1, 90) n)::tsvector" ;;
  bytea) value="decode(repeat('ab', 400), 'hex')" ;;
  varbit | 'bit(4000)') value="repeat('10', 2000)::$type" ;;
  numeric | 'numeric(900,2)') value="repeat('9', 800)::$type" ;;
  path) value="polygon(40, circle(point(0, 0), 5))::path" ;;
  polygon) value="polygon(40, circle(point(0, 0), 5))" ;;
  numrange) value="numrange(1, repeat('9', 800)::numeric)" ;;
  'json[]') value="array_fill('{}'::json, ARRAY[200])" ;;
  'uuid[]') value="array_fill(gen_random_uuid(), ARRAY[200])" ;;
  'bytea[]') value="array_fill('ab'::bytea, ARRAY[200])" ;;
  'boolean[]') value="array_fill(true, ARRAY[200])" ;;
  'date[]' | 'timestamp[]' | 'timestamptz[]') value="array_fill('2026-01-01'::${type%??}, ARRAY[200])" ;;
  'time[]' | 'timetz[]') value="array_fill('10:00'::${type%??}, ARRAY[200])" ;;
  'inet[]') value="array_fill('10.0.0.1'::inet, ARRAY[200])" ;;
  'int4range[]') value="array_fill('[1,5)'::int4range, ARRAY[200])" ;;
  "mood_${id}[]") value="array_fill('fine'::mood_$id, ARRAY[200])" ;;
  *) value="array_fill(1, ARRAY[200])::$type" ;;
  esac
  large_columns+=("optional_$i" "required_$i")
  definitions+=("optional_$i $type" "required_$i $type NOT NULL")
  values+=("$value" "$value")
done
pg -c "CREATE TABLE $documents (id int PRIMARY KEY, n int NOT NULL, $(IFS=,; echo "${definitions[*]}")) WITH (toast_tuple_target = 128);
  ALTER TABLE $documents $(printf 'ALTER %s SET STORAGE EXTERNAL,' "${large_columns[@]}" | sed 's/,$//');
  INSERT INTO $documents SELECT g, 0, $(IFS=,; echo "${values[*]}") FROM generate_series(1, 20) g"
# While a transaction that has written stays open, and the source has read a
# change made after it began, Debezium holds the rows it copied until the next
# change of a synced table, and drops those that it changes. Opens such a
# transaction until the table is copied, and runs the SQL beside it every so many
# seconds.
declare -a writers
start_writers() {
  local table=$1 copied="EXIT WHEN (SELECT count(*) FROM pg_class WHERE relname = '${1}_copied') > 0"
  pg -c "DO \$\$ BEGIN PERFORM pg_current_xact_id(); FOR i IN 1..3000 LOOP PERFORM pg_sleep(0.5); $copied; END LOOP; END \$\$" &
  writers=($!)
  sleep 2
  pg -c "UPDATE customers SET name = name WHERE id = (SELECT min(id) FROM customers)"
  pg -c "DO \$\$ BEGIN FOR i IN 1..3000 LOOP $2; PERFORM pg_sleep($3); COMMIT; $copied; END LOOP; END \$\$" &
  writers+=($!)
}
end_writers() {
  local writer
  pg -c "CREATE TABLE ${1}_copied ()"
  for writer in "${writers[@]}"; do
    wait "$writer" || die "a writer beside the copy of $1 failed"
  done
}
add_table() {
  kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type json \
    -p "[{\"op\":\"add\",\"path\":\"/spec/tables/-\",\"value\":{\"schema\":\"public\",\"name\":\"$1\"}}]" >/dev/null
}
# How many copied rows Debezium dropped for a newer change.
superseded() { kubectl -n "$namespace" logs changeport-connect-connect-0 | grep -c "Removed .* from window" || true; }
cdcsql -step add -tables "public.$documents" | pg
superseded_before=$(superseded)
start_writers "$documents" "UPDATE $documents SET n = n + 1" 0.5
add_table "$documents"
wait_snapshot "$documents" Done
end_writers "$documents"
wait_phase Streaming
[[ $(superseded) -gt $superseded_before ]] || die "no update came while a row of $documents was copied, so the test shows nothing"

# Every change sends a batch of about 1,000 copied rows, so the table has several,
# and each update of it comes with a column that goes, which moves those after it.
# Every 500th row is large.
# Before that, the worker is killed, and the first change that the restarted
# source reads is one of the table, whose serial key Postgres announces otherwise
# than its catalog has it: the source reads the batch it holds again, and only that.
log "Nor does a copy lose, mix up or repeat rows when its worker is killed and columns are dropped meanwhile"
spares=20
pg -c "CREATE TABLE $drafts (id serial PRIMARY KEY, n int NOT NULL, $(printf "spare_%s text DEFAULT 'spare', " $(seq $spares)) title text, body text);
  ALTER TABLE $drafts ALTER title SET STORAGE EXTERNAL, ALTER body SET STORAGE EXTERNAL;
  INSERT INTO $drafts (id, n, title, body) SELECT g, 0, repeat('title ' || g, size), repeat('body ' || g, size) FROM generate_series(1, 12000) g, LATERAL (SELECT CASE WHEN g % 500 = 0 THEN 400 ELSE 1 END) s(size)"
cdcsql -step add -tables "public.$drafts" | pg
start_writers "$drafts" "UPDATE customers SET name = name WHERE id = (SELECT min(id) FROM customers)" 5
add_table "$drafts"
rows_copied() { source_field ".status.tables[?(@.name==\"$drafts\")].rowsCopied"; }
for _ in $(seq 600); do
  [[ $(rows_copied) -ge 3000 ]] && break
  sleep 1
done
[[ $(rows_copied) -ge 3000 ]] || die "fewer than 3,000 rows of $drafts were read after 10 minutes"
kubectl -n "$namespace" delete pod changeport-connect-connect-0 --grace-period=0 --force >/dev/null 2>&1 ||
  die "could not kill the Connect worker's pod changeport-connect-connect-0"
pg -c "UPDATE $drafts SET n = 0 WHERE id % 500 = 0"
read_again() { kubectl -n "$namespace" logs changeport-connect-connect-0 2>/dev/null | grep -c "Table 'public.$drafts' changed while rows of it were copied" || true; }
for _ in $(seq 300); do
  [[ $(read_again) -gt 0 ]] && break
  sleep 1
done
read_again_before=$(read_again)
[[ $read_again_before -gt 0 ]] || die "the restarted source did not read a batch of $drafts again after 5 minutes"
pg -c "DO \$\$ BEGIN FOR i IN 1..$spares LOOP EXECUTE 'ALTER TABLE $drafts DROP COLUMN spare_' || i; UPDATE $drafts SET n = i WHERE id % 500 = 0; COMMIT; PERFORM pg_sleep(0.5); COMMIT; END LOOP; END \$\$"
wait_snapshot "$drafts" Done
end_writers "$drafts"
wait_phase Streaming

# An insert has every value: a second row made from each, to compare with what
# a consumer has of the first, going by the header.
pg -c "UPDATE $documents SET n = -1 WHERE id = 1;
  INSERT INTO $documents SELECT id + 100000, n, $(IFS=,; echo "${large_columns[*]}") FROM $documents ORDER BY id;
  INSERT INTO $drafts SELECT id + 100000, n, title, body FROM $drafts ORDER BY id"
cat >"$work/large.py" <<'PYTHON'
import json, os, sys
from collections import Counter
from topics import messages

topic = os.environ["TOPIC"]
rows, unavailable, sent, copied = {}, [], [], Counter()
for key, value, headers in messages(topic):
    if value is None or value["after"] is None:
        continue
    row, before = value["after"], rows.get(key["id"], {})
    unavailable = json.loads(headers.get("__debezium.unavailable.after", b"[]"))
    sent.append((key["id"], {name: value for name, value in row.items() if name not in ("id", "n", *unavailable)}))
    copied[key["id"]] += value["op"] == "r"
    for name in unavailable:
        row[name] = before.get(name, "never arrived")
    if row["n"] == -1 and key["id"] == 1:
        print("named:", json.dumps(unavailable))
    rows[key["id"]] = row
originals = [id for id in rows if id < 100000]
if len(originals) != int(os.environ["ROWS"]) or len(rows) != 2 * len(originals):
    sys.exit(f"{topic} has {len(originals)} rows, and {len(rows) - len(originals)} made from them")
wrong = [(id, name) for id in originals for name, want in rows[id + 100000].items() if name not in ("id", "n") and rows[id][name] != want]
if wrong:
    sys.exit(f"{topic} has wrong values, such as of {wrong[:5]}: {str([rows[id].get(name) for id, name in wrong[:3]])[:400]}")
# A later message of a row would hide a wrong one.
wrong = [(id, name) for id, row in sent if id < 100000 for name, value in row.items() if value != rows[id + 100000].get(name, value)]
if wrong:
    sys.exit(f"{topic} has messages with wrong values, such as of {wrong[:5]}")
repeated = [id for id, times in copied.items() if times > 1]
if repeated:
    sys.exit(f"{topic} has {len(repeated)} rows copied more than once, such as {repeated[:5]}")
print("ROWS ARE COMPLETE")
PYTHON
for table in "$documents 20" "$drafts 12000"; do
  read -r table count <<<"$table"
  for _ in $(seq 20); do
    rows=$(python_client large.py "$source_name.public.$table" "$count") && break
    sleep 3
  done
  grep -q "ROWS ARE COMPLETE" <<<"$rows" || die "$rows"
  [[ $table != "$documents" ]] || named=$(sed -n 's/^named: //p' <<<"$rows")
done
[[ $(jq -c . <<<"$named") == "$(printf '%s\n' "${large_columns[@]}" | jq -Rnc '[inputs]')" ]] ||
  die "the update names the columns it has no values of as '$named', want ${large_columns[*]}"

[[ $(read_again) -gt $read_again_before ]] ||
  die "$drafts did not change while its rows were copied, so the test shows nothing"

log "A removed table stops streaming, and keeps its topic"
orders_before=$(message_count "$source_name.public.orders")
cdcsql -step remove -tables "public.orders,public.$readings,public.$documents,public.$drafts" -remaining "public.customers,public.$invoices" | pg
kubectl -n "$namespace" patch --as "$console" postgressource "$source_name" --type merge \
  -p "{\"spec\":{\"tables\":[{\"schema\":\"public\",\"name\":\"customers\"},{\"schema\":\"public\",\"name\":\"$invoices\"}]}}" >/dev/null
for _ in $(seq 30); do
  [[ $(source_field '.status.tables[*].name') == "customers $invoices" ]] && break
  sleep 2
done
[[ $(source_field '.status.tables[*].name') == "customers $invoices" ]] || die "the source's tables are $(source_field '.status.tables[*].name') after removing orders"
# Kafka Connect restarts the connector without the table.
connector_field() { kubectl -n "$namespace" get kafkaconnector "$source_name-$id" -o jsonpath="{$1}"; }
for _ in $(seq 60); do
  if [[ $(connector_field '.spec.config.table\.include\.list') != *orders* &&
    $(connector_field .status.observedGeneration) == $(connector_field .metadata.generation) &&
    $(connector_field '.status.connectorStatus.tasks[0].state') == RUNNING ]]; then
    break
  fi
  sleep 2
done
# Changes to both tables in one transaction: once the customer's arrives,
# the order's would have too.
pg -c "BEGIN; INSERT INTO customers (id, name, email) VALUES (900003, '$marker-after-removal', '$marker-3@example.com');
  INSERT INTO orders (id, customer_id, amount) VALUES (900003, 900003, 1); COMMIT"
wait_message "$customers_topic" "$marker-after-removal"
[[ $(message_count "$source_name.public.orders") == "$orders_before" ]] || die "a removed table's change reached its topic"
pg -c "DELETE FROM orders WHERE id = 900003; DELETE FROM customers WHERE id = 900003"

log "Deleting the source drops its slot and its credentials"
# Its subjects go first, the source paused: deleting the customer's last
# source removes the registry with Connect, and the registry keeps them
# otherwise. So the source deleted here is stopped; web/e2e's sources spec
# deletes a streaming one.
delete_source_subjects "$namespace" "$source_name"
listed=$(registry /subjects) || die "the registry did not answer, so the test cannot tell whether it keeps source $source_name's subjects"
subjects=$(jq -r '.[]' <<<"$listed") || die "the registry's answer is not a list of subjects: $listed"
left=$(grep -E "(^|[.])(${source_name}|${source_name//-/_})[.-]" <<<"$subjects") &&
  die "the registry keeps source $source_name's subjects:"$'\n'"$left"
kubectl -n "$namespace" delete --as "$console" postgressource "$source_name" --wait=false >/dev/null
kubectl -n "$namespace" wait --for=delete "postgressource/$source_name" --timeout=3m >/dev/null
[[ -z $(slot_active) ]] || die "the slot $slot is left after the source was deleted"
if kubectl -n "$namespace" get secret changeport-connect-sources -o jsonpath='{.data}' | grep "\"$source_name\"" >/dev/null; then
  die "source $source_name's password is left in the Connect worker's Secret"
fi
log "CDC test passed: source $source_name copied its tables and streamed their changes, paused and resumed, added and removed a table, and dropped its slot"
