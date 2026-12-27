#!/usr/bin/env bash
# Tests custom sources end to end on kind (docs/custom-sources.md), driving
# CustomSources with kubectl as the console will: two sources bring up the
# registry and its gateway without Kafka Connect; each gets a Kafka user
# that writes only its topics, which the customer's own user may read but
# not write; a topic's values are held fully compatible from before their
# first version; a compacted topic and one whose key has two versions don't
# join, and the status says why; through the registry gateway, a source's
# Python and Java programs register its topics' schemas, the same key from
# both, while a source registers no other subject, nobody changes a topic's
# key or a source's rules, and registering keeps working while a new source
# rolls the gateway and while it restarts; the gateway refuses a source
# nothing from the moment it is ready, once added, given a topic or a new
# password, and it stays ready while another rolls the gateway; rotating a
# source's password stops its running producer within a minute while the
# other source's keeps writing, and the new password from a fresh
# client.properties works; deleting a source stops its credentials within a
# minute, keeps the customer's user from writing the topic the other source
# still writes, and leaves the topics and their schemas.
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
late="late-$run"
work=$(mktemp -d)

ensure_kubectl
pull_images "$PYTHON_IMAGE" "$MAVEN_IMAGE"
field() { kubectl -n "$namespace" get customsource "$1" -o jsonpath="{$2}" 2>/dev/null; }
ready_message() { field "$1" '.status.conditions[?(@.type=="Ready")].message'; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Calls the registry gateway as a user, as a client outside the cluster
# does, and prints its answer and status.
# Usage: gateway_as <user> <password> <path> [curl arguments]
gateway_as() {
  docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" -s -m 10 --cacert /config/ca.crt \
    -u "$1:$2" -H 'Content-Type: application/vnd.schemaregistry.v1+json' -w ' %{http_code}' "https://$REGISTRY_HOST$3" "${@:4}"
}
# Calls the registry gateway as the customer's own user.
gateway() { gateway_as "$admin_user" "$admin_password" "$@"; }
# Checks that the gateway answers a call with a status and a message.
# Usage: gateway_refuses <user> <password> <status> <message> <path> [curl arguments]
gateway_refuses() {
  local answer
  answer=$(gateway_as "$1" "$2" "${@:5}")
  [[ $answer == *" $3" && $(jq -r .message <<<"${answer% *}" 2>/dev/null) == "$4" ]] ||
    die "$1: ${*:5} = $answer, want $3 saying \"$4\""
}
# Calls the registry itself, in its pod, which the gateway keeps custom
# sources' schemas from.
registry() {
  kubectl -n "$namespace" exec deploy/changeport-registry -- curl -sf -m 10 -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
    "http://localhost:8080/apis/ccompat/v7$1" "${@:2}"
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
# Waits until a source is Ready as its spec is now, within 3 minutes.
wait_ready_as_changed() {
  for _ in $(seq 360); do
    [[ $(field "$1" '.status.conditions[?(@.type=="Ready")].status}/{.status.conditions[?(@.type=="Ready")].observedGeneration') == "True/$(field "$1" .metadata.generation)" ]] && return
    sleep 0.5
  done
  die "source $1 is not ready: $(ready_message "$1")"
}
# Checks that the gateway answers a source's user 200 to a request sent
# twice a second for 20 seconds, each on a new connection, as programs that
# start once the source is ready would: gateways that don't know it yet
# would refuse some, and then lock the address out.
# Usage: never_refused <source> <when> <path> [curl arguments]
never_refused() {
  local statuses
  statuses=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" -e "AUTH=source-$1:$(source_password "$1")" --entrypoint sh "$KAFKA_IMAGE" -c '
    for _ in $(seq 40); do
      curl -s -m 10 --cacert /config/ca.crt -u "$AUTH" -H "Content-Type: application/vnd.schemaregistry.v1+json" -o /dev/null -w "%{http_code}\n" "$@"
      sleep 0.5
    done' sh "https://$REGISTRY_HOST$3" "${@:4}" | sort | uniq -c | tr -s ' \n' ' ')
  [[ $statuses == " 40 200 " ]] || die "the gateway answered source $1 $statuses(count status) once it was ready $2, want 200 only"
}
source_password() { kubectl -n "$namespace" get secret "source-$1" -o jsonpath='{.data.password}' 2>/dev/null | base64 -d; }
# Writes the client.properties of a source's user, with its password now.
source_properties() {
  local password
  password=$(source_password "$1")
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
# grep reads all of a pipe: a -q that stops at the first match fails the
# pipe under pipefail while its writer has more to write.
producer_failed() { docker logs "$1" 2>&1 | grep -E "SaslAuthenticationException|Authentication failed" >/dev/null; }
# Starts registering a source's key and value schemas of payments through
# the gateway in the background, five times a second, as a source's program
# that starts often would, printing each answer's status and when it was
# asked for, and why there was none.
start_registering() {
  local args=() arg
  for arg in "${KAFKA_CLIENT[@]}"; do [[ $arg == --rm ]] || args+=("$arg"); done
  docker run -d --name "$1" "${args[@]}" "${REGISTRY_CLIENT[@]}" -e "AUTH=source-$2:$(source_password "$2")" \
    -e "URL=https://$REGISTRY_HOST/subjects/$payments" --entrypoint sh "$KAFKA_IMAGE" -c '
      while :; do
        for part in key value; do
          curl -s -m 10 --cacert /config/ca.crt -u "$AUTH" -H "Content-Type: application/vnd.schemaregistry.v1+json" \
            -o /dev/null -w "%{http_code} at $(date -u +%T), in %{time_total}s %{errormsg}\n" -X POST --data-binary "@/config/payments-$part.json" "$URL-$part/versions"
        done
        sleep 0.2
      done' >/dev/null
}
# Deletes the test's subjects, and prints those the registry still lists.
# They go while a source keeps the registry up: deleting the last source
# removes the registry, whose subjects would stay.
delete_test_subjects() {
  local subject listed
  for subject in "$payments-key" "$payments-value" "$orders-key" "$other-key" "$keyed-key"; do
    registry "/subjects/$subject" -X DELETE >/dev/null 2>&1 || true
    registry "/subjects/$subject?permanent=true" -X DELETE >/dev/null 2>&1 || true
  done
  listed=$(registry /subjects) || { echo "(the registry did not list its subjects)"; return; }
  jq -r '.[]' <<<"$listed" | grep -E -- "-$run-(key|value)$" || true
}
cleanup() {
  docker rm -f "$shop-producer" "$pos-producer" "$shop-registering" >/dev/null 2>&1 || true
  delete_test_subjects >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete customsource "$shop" "$pos" "$late" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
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
read=$(kafka kafka-console-consumer.sh --consumer.config /config/client.properties --topic "$orders" --from-beginning --max-messages 5 --timeout-ms 30000 2>&1) ||
  die "the customer's user could not read $orders: $read"
# The tool prints its own notices among the messages, each of which is the
# run's number.
[[ $(grep -cx "$run" <<<"$read") == 5 ]] || die "the customer's user read $(grep -cx "$run" <<<"$read") messages of $orders, want 5:"$'\n'"$read"
# Each source's writes have a series of their own on the brokers it wrote to.
metrics=""
for broker in $(kubectl -n "$namespace" get pods -l "strimzi.io/cluster=$customer,strimzi.io/broker-role=true" -o name); do
  metrics+=$(kubectl get --raw "/api/v1/namespaces/$namespace/pods/${broker#pod/}:9404/proxy/metrics")$'\n'
done
grep -q "kafka_server_produce_byte_rate{.*user=\"source-$shop\"" <<<"$metrics" || die "no broker reports a produce rate of user source-$shop"

log "Source $shop's Python and Java programs register its schemas through the gateway, the same key from both"
shop_password=$(source_password "$shop")
pos_password=$(source_password "$pos")
# Python's schema is as a person writes it, Java's as Avro prints it.
cat >"$work/register.py" <<'PYTHON'
# Writes a message to a custom source's topic as its program would, its Avro
# key and value registered by Confluent's serializer through the registry
# gateway, then checks that a value under its record name is refused.
import os, sys
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

KEY = """{
  "type": "record",
  "name": "Key",
  "fields": [
    {"name": "id", "type": "long"}
  ]
}"""
user, password, topic = os.environ["KAFKA_USERNAME"], os.environ["KAFKA_PASSWORD"], os.environ["TOPIC"]
registry = SchemaRegistryClient({"url": os.environ["REGISTRY"], "basic.auth.user.info": f"{user}:{password}", "ssl.ca.location": "/config/ca.crt", "timeout": 30})
key, value = AvroSerializer(registry, KEY), AvroSerializer(registry, os.environ["VALUE_SCHEMA"])
producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "security.protocol": "SASL_SSL", "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": user, "sasl.password": password, "ssl.ca.location": "/config/ca.crt",
})
failed = []
producer.produce(topic, key=key({"id": 1}, SerializationContext(topic, MessageField.KEY)),
                 value=value({"id": 1, "note": "python"}, SerializationContext(topic, MessageField.VALUE)),
                 on_delivery=lambda error, _: error and failed.append(error))
if producer.flush(30) or failed:
    sys.exit(f"the message was not written: {failed}")
print("PYTHON WROTE")
record_name = AvroSerializer(registry, os.environ["VALUE_SCHEMA"], conf={"subject.name.strategy": record_subject_name_strategy})
try:
    record_name({"id": 2, "note": ""}, SerializationContext(topic, MessageField.VALUE))
    sys.exit("a value was registered under its record name")
except SchemaRegistryError as error:
    print("RECORD NAME REFUSED:", error)
PYTHON
mkdir -p "$work/writer/src/main/java"
cat >"$work/writer/pom.xml" <<POM
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>test</groupId>
  <artifactId>source-writer</artifactId>
  <version>1</version>
  <properties>
    <maven.compiler.release>21</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
  </properties>
  <repositories>
    <repository><id>confluent</id><url>https://packages.confluent.io/maven/</url></repository>
  </repositories>
  <dependencies>
    <dependency><groupId>io.confluent</groupId><artifactId>kafka-avro-serializer</artifactId><version>$CONFLUENT_SERIALIZER</version></dependency>
    <dependency><groupId>org.apache.avro</groupId><artifactId>avro</artifactId><version>$AVRO</version></dependency>
  </dependencies>
</project>
POM
cat >"$work/writer/src/main/java/Writer.java" <<'JAVA'
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.io.FileInputStream;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

// Writes a message to a custom source's topic as its program would, its Avro
// key and value registered by Confluent's serializer through the registry
// gateway.
public class Writer {
  public static void main(String[] args) throws Exception {
    Properties config = new Properties();
    try (var in = new FileInputStream("/config/" + System.getenv("PROPERTIES"))) {
      config.load(in);
    }
    config.put("key.serializer", KafkaAvroSerializer.class.getName());
    config.put("value.serializer", KafkaAvroSerializer.class.getName());
    config.put("schema.registry.url", System.getenv("REGISTRY"));
    config.put("basic.auth.credentials.source", "USER_INFO");
    config.put("basic.auth.user.info", System.getenv("KAFKA_USERNAME") + ":" + System.getenv("KAFKA_PASSWORD"));
    config.put("schema.registry.ssl.truststore.type", "PEM");
    config.put("schema.registry.ssl.truststore.location", "/config/ca.crt");
    var key = new GenericData.Record(new Schema.Parser().parse(
        "{\"type\":\"record\",\"name\":\"Key\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"));
    key.put("id", 2L);
    var value = new GenericData.Record(new Schema.Parser().parse(System.getenv("VALUE_SCHEMA")));
    value.put("id", 2L);
    value.put("note", "java");
    try (var producer = new KafkaProducer<Object, Object>(config)) {
      producer.send(new ProducerRecord<>(System.getenv("TOPIC"), key, value)).get();
    }
    System.out.println("JAVA WROTE");
  }
}
JAVA
clients=(-e "REGISTRY=https://$REGISTRY_HOST" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=source-$shop" -e "KAFKA_PASSWORD=$shop_password"
  -e "TOPIC=$payments" -e "VALUE_SCHEMA=$v2" -e PROPERTIES=shop.properties)
wrote=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" "${clients[@]}" "$PYTHON_IMAGE" sh -c \
  "pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON' && python /config/register.py" 2>&1) ||
  die "source $shop's Python program failed:"$'\n'"$wrote"
grep -q "^PYTHON WROTE" <<<"$wrote" || die "source $shop's Python program wrote nothing:"$'\n'"$wrote"
grep -q "^RECORD NAME REFUSED: .*TopicNameStrategy" <<<"$wrote" || die "a record name subject was not refused for the topic name strategy:"$'\n'"$wrote"
prepare_maven_client
wrote=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" "${MAVEN_CLIENT[@]}" "${clients[@]}" "$MAVEN_IMAGE" bash -c 'set -eo pipefail
  cp -R /config/writer /tmp/writer && cd /tmp/writer
  '"$MAVEN_BUILD"'
  java -cp "target/classes:$(cat classpath)" Writer' 2>&1) || die "source $shop's Java program failed:"$'\n'"$wrote"
grep -q "^JAVA WROTE" <<<"$wrote" || die "source $shop's Java program wrote nothing:"$'\n'"$wrote"
[[ $(gateway "/subjects/$payments-key/versions") == "[1] 200" ]] || die "the keys of $payments: $(gateway "/subjects/$payments-key/versions")"
[[ $(gateway "/subjects/$payments-value/versions") == "[1,2] 200" ]] || die "the values of $payments: $(gateway "/subjects/$payments-value/versions")"

log "Nobody changes the key of $payments or $shop's rules, and $shop registers no other subject"
key_changed="The key of topic $payments, of custom source $shop, can't change: its fields are what destinations merge rows by. Write to a new topic."
for user in "$admin_user:$admin_password" "source-$shop:$shop_password"; do
  gateway_refuses "${user%%:*}" "${user#*:}" 409 "$key_changed" "/subjects/$payments-key/versions" -X POST -d "$(schema "$key2")"
  gateway_refuses "${user%%:*}" "${user#*:}" 403 \
    "The compatibility of $payments-value is the platform's to set, for custom source $shop: every version must read, and be read by, every other." \
    "/config/$payments-value" -X PUT -d '{"compatibility":"NONE"}'
  gateway_refuses "${user%%:*}" "${user#*:}" 403 \
    "The schemas of $payments-value belong to custom source $shop, whose topic's consumers may still read them, and cannot be deleted." \
    "/subjects/$payments-value/versions/1" -X DELETE
done
strategy() {
  echo "Custom source $1 registers schemas only under its topics' subjects, <topic>-key and <topic>-value, as the serializers' default subject name strategy, TopicNameStrategy, names them."
}
gateway_refuses "source-$shop" "$shop_password" 403 "$(strategy "$shop")" "/subjects/$other-value/versions" -X POST -d "$(schema "$v1")"
gateway_refuses "source-$shop" "$shop_password" 403 "$(strategy "$shop")" "/subjects/Payment/versions" -X POST -d "$(schema "$v1")"
gateway_refuses "source-$pos" "$pos_password" 403 "$(strategy "$pos")" "/subjects/$payments-value/versions" -X POST -d "$(schema "$v2")"
gateway_refuses "source-$shop" "$shop_password" 403 "Custom source $shop may only register its topics' schemas; an admin's credentials change the rest." \
  "/subjects/$other-value" -X DELETE
gateway_refuses "source-$shop" "$shop_password" 403 "The registry's global compatibility is the platform's to set." /config -X PUT -d '{"compatibility":"NONE"}'
[[ $(gateway_as "source-$shop" wrong /subjects) == *" 401" ]] || die "source $shop's user signs in with a wrong password"
# The registry takes post as POST, which the rules must see as one.
[[ $(gateway "/subjects/$payments-key/versions" -X post -d "$(schema "$key2")") == *" 405" ]] || die "the gateway passed on a lowercase post"
# Looking deleted versions up would find an old key.
gateway_refuses "$admin_user" "$admin_password" 409 "$key_changed" "/subjects/$payments-key/versions?deleted=true" -X POST -d "$(schema "$key2")"
# Both sources write $orders, which has no key yet: registering two keys at
# once leaves one, whichever lands first.
gateway_as "source-$shop" "$shop_password" "/subjects/$orders-key/versions" -X POST -d "$(schema "$key1")" >"$work/shop-key" &
shop_registering=$!
gateway_as "source-$pos" "$pos_password" "/subjects/$orders-key/versions" -X POST -d "$(schema "$key2")" >"$work/pos-key" &
# Only these two: lib.sh keeps the Mac awake in the background too.
wait "$shop_registering" $!
answers="$(<"$work/shop-key") / $(<"$work/pos-key")"
[[ $(gateway "/subjects/$orders-key/versions") == "[1] 200" ]] || die "two keys of $orders registered at once ($answers): $(gateway "/subjects/$orders-key/versions")"
statuses=$(for answer in shop-key pos-key; do grep -o '[0-9]*$' "$work/$answer"; done | sort | tr '\n' ' ')
[[ $statuses == "200 409 " ]] || die "two keys of $orders registered at once were answered $answers, want one 200 and one 409"

log "Registering keeps working while source $late rolls the gateway, and while it restarts"
schema "$key1" >"$work/payments-key.json"
schema "$v2" >"$work/payments-value.json"
start_registering "$shop-registering" "$shop"
# A key subject whose versions were all deleted before its topic joins has
# no key.
[[ $(gateway "/subjects/$other-key/versions" -X POST -d "$(schema "$key1")") == *" 200" ]] || die "could not register a key of $other"
[[ $(gateway "/subjects/$other-key" -X DELETE) == "[1] 200" ]] || die "could not delete the key of $other"
kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $late, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$other]}
SOURCE
added=$(date +%s)
while [[ $(field "$late" .status.phase) != Ready ]]; do
  [[ $(field "$shop" .status.phase) == Ready ]] || die "source $shop is not ready while source $late rolls the gateway: $(ready_message "$shop")"
  (($(date +%s) - added < 180)) || die "source $late is not ready after 3 minutes: $(ready_message "$late")"
  sleep 0.5
done
log "Source $late was ready after $(($(date +%s) - added)) seconds"
never_refused "$late" "as a new source" /subjects
[[ $(gateway_as "source-$late" "$(source_password "$late")" "/subjects/$other-key/versions" -X POST -d "$(schema "$key2")") == *" 200" ]] ||
  die "source $late could not register a key of $other, whose old key was deleted"
kubectl -n "$namespace" patch customsource "$late" --type merge -p "{\"spec\":{\"topics\":[\"$other\",\"$payments\"]}}" >/dev/null
wait_ready_as_changed "$late"
never_refused "$late" "with topic $payments" "/subjects/$payments-value/versions" -X POST --data-binary @/config/payments-value.json
kubectl -n "$namespace" rollout restart deploy/changeport-registry-gateway >/dev/null
wait_registry_gateway_rolled "$customer"
statuses=$(docker logs "$shop-registering" 2>&1)
docker rm -f "$shop-registering" >/dev/null
registered=$(grep -c '^200 ' <<<"$statuses" || true)
failures=$(grep -v '^200 ' <<<"$statuses" || true)
[[ -z $failures ]] || die "$(wc -l <<<"$failures" | tr -d ' ') of $(wc -l <<<"$statuses" | tr -d ' ') registrations failed while the gateway rolled:"$'\n'"$failures"
((registered >= 100)) || die "only $registered registrations went through while the gateway rolled"
log "$registered registrations went through while the gateway rolled twice"
kubectl -n "$namespace" delete customsource "$late" --timeout=3m >/dev/null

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
for _ in $(seq 45); do
  producer_failed "$shop-producer" && break
  sleep 2
done
producer_failed "$shop-producer" || die "source $shop's producer kept writing with the old password: $(docker logs --tail 5 "$shop-producer" 2>&1)"
if producer_failed "$pos-producer" || [[ $(docker inspect -f '{{.State.Running}}' "$pos-producer") != true ]]; then
  die "source $pos's producer stopped while $shop's password rotated: $(docker logs --tail 5 "$pos-producer" 2>&1)"
fi
if logs_in shop-old.properties; then die "the old password of $shop still logs in"; fi
wait_reason "$shop" Ready
never_refused "$shop" "with its new password" /subjects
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
