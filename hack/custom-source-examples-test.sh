#!/usr/bin/env bash
# Tests the producer examples of the custom sources doc
# (site/content/docs/custom-sources.md) on kind, as a custom source's
# program would run them: each, taken from the doc as it is written, writes
# an order to a topic of a custom source and deletes it, with the source's
# own credentials, its Avro schemas registered through the registry gateway,
# from outside the cluster. The examples run unchanged: their containers
# trust the local CA, as customers' machines trust the public authorities
# that issue production certificates. All four share one key and one value
# schema, so the topic ends with one version of each. Then each writes the
# same orders to a topic of three partitions, and every order must land on
# one partition only, whichever language wrote it.
# Usage: hack/custom-source-examples-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
doc="$ROOT/site/content/docs/custom-sources.md"
run=$RANDOM
source="examples-$run"
shown="examples-shown-$run"
shared="examples-shared-$run"
orders=12
languages=(java python go node)
work=$(mktemp -d)

# The versions the examples run with, besides hack/lib.sh's.
FRANZ_GO_SR=v1.9.0
TWMB_AVRO=v1.11.0
CONFLUENT_SCHEMAREGISTRY_JAVASCRIPT=1.11.0

ensure_kubectl
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Calls the registry itself, in its pod.
registry() { kubectl -n "$namespace" exec deploy/changeport-registry -- curl -sf -m 10 "http://localhost:8080/apis/ccompat/v7$1" "${@:2}"; }
# Deletes the test's subjects, while the source keeps the registry up, and
# prints those the registry still lists.
delete_test_subjects() {
  local topic part listed
  for topic in "$shown" "$shared"; do
    for part in key value; do
      registry "/subjects/$topic-$part" -X DELETE >/dev/null 2>&1 || true
      registry "/subjects/$topic-$part?permanent=true" -X DELETE >/dev/null 2>&1 || true
    done
  done
  listed=$(registry /subjects) || { echo "(the registry did not list its subjects)"; return; }
  jq -r '.[]' <<<"$listed" | grep -E -- "-$run-(key|value)$" || true
}
cleanup() {
  delete_test_subjects >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete customsource "$source" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  for topic in "$shown" "$shared"; do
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

log "Custom source examples test for customer $customer: source $source writes $shown and $shared"
for topic in "$shown" "$shared"; do
  kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$topic" --partitions 3 >/dev/null
done
kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $source, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$shown, $shared]}
SOURCE
kubectl -n "$namespace" wait --for=condition=Ready "customsource/$source" --timeout=3m >/dev/null ||
  die "source $source is not ready: $(kubectl -n "$namespace" get customsource "$source" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}')"
kubectl -n "$namespace" rollout status deploy/changeport-registry --timeout=5m >/dev/null
kubectl -n "$namespace" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
prepare_registry_client "$customer" "$work"
password=$(kubectl -n "$namespace" get secret "source-$source" -o jsonpath='{.data.password}' | base64 -d)
[[ -n $password ]] || die "source $source's user has no password"
# The gateway's pods may start before Strimzi writes the source's Secret,
# which the kubelet then mounts within its sync period.
signed_in=false
for _ in $(seq 36); do
  status=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" -s -m 10 --cacert /config/ca.crt \
    -u "source-$source:$password" -o /dev/null -w '%{http_code}' "https://$REGISTRY_HOST/subjects" || true)
  [[ $status == 200 ]] && { signed_in=true; break; }
  sleep 5
done
[[ $signed_in == true ]] || die "source $source's user cannot sign in to the registry gateway 3 minutes after the source was ready: $status"

# Each example as the doc has it, and a copy that takes its order's ID from
# ORDER_ID, the only line changed.
mkdir -p "$work"/{java,python,go,node}/{shown,shared}
declare -A file=([java]=Example.java [python]=example.py [go]=main.go [node]=example.js)
declare -A heading=([java]=Java [python]=Python [go]=Go [node]=Node.js)
declare -A syntax=([java]=java [python]=python [go]=go [node]=js)
declare -A order=(
  [java]='s|long orderId = 1042;|long orderId = Long.parseLong(System.getenv("ORDER_ID"));|'
  [python]='s|^order_id = 1042$|order_id = int(os.environ["ORDER_ID"])|'
  [go]='s|orderID := int64(1042)|var orderID int64; fmt.Sscan(os.Getenv("ORDER_ID"), \&orderID)|'
  [node]='s|const orderId = 1042;|const orderId = Number(process.env.ORDER_ID);|'
)
for language in "${languages[@]}"; do
  shown_file="$work/$language/shown/${file[$language]}"
  doc_example "$doc" "### ${heading[$language]}" "${syntax[$language]}" >"$shown_file"
  [[ -s $shown_file ]] || die "the doc has no ${heading[$language]} example"
  sed "${order[$language]}" "$shown_file" >"$work/$language/shared/${file[$language]}"
  if cmp -s "$shown_file" "$work/$language/shared/${file[$language]}"; then
    die "the doc's ${heading[$language]} example has no order 1042 to vary"
  fi
done
# Java reads the source's client.properties.
for copy in shown shared; do
  sed -E "s/username=\"[^\"]+\" password=\"[^\"]+\"/username=\"source-$source\" password=\"$password\"/" \
    "$work/client.properties" >"$work/java/$copy/client.properties"
  grep -q "username=\"source-$source\"" "$work/java/$copy/client.properties" || die "could not write source $source's client.properties"
done
cat >"$work/java/pom.xml" <<POM
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>test</groupId>
  <artifactId>example</artifactId>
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
  </dependencies>
</project>
POM

# Trusts the local CA besides the public ones, as the system does.
# shellcheck disable=SC2016 # these expand in the containers
trust='mkdir -p /etc/ssl/certs && cat /config/ca.crt >>/etc/ssl/certs/ca-certificates.crt && export SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt'
# Runs a language's example once as the doc has it against one topic, then
# its copy once per order against the other, in one container that installs
# its client as the doc says.
# Usage: run_example <language> <image> <setup> <build and run>
run_example() {
  local language=$1 output
  log "Running the doc's ${heading[$language]} example"
  # shellcheck disable=SC2016 # it expands in the container
  if ! output=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=source-$source" \
    -e "KAFKA_PASSWORD=$password" -e "SCHEMA_REGISTRY_URL=https://$REGISTRY_HOST" -e "SHOWN=$shown" -e "SHARED=$shared" -e "ORDERS=$orders" \
    -v "$work/$language:/example:ro" "$2" bash -c "set -eo pipefail
      cp -R /example /app && cd /app
      $3"'
      cd /app/shown && export TOPIC=$SHOWN && example
      cd /app/shared && export TOPIC=$SHARED
      for ORDER_ID in $(seq "$ORDERS"); do export ORDER_ID; example; done' 2>&1); then
    die "the doc's ${heading[$language]} example failed:"$'\n'"$output"
  fi
  grep -qx "$language wrote and deleted order 1042" <<<"$output" || die "the doc's ${heading[$language]} example wrote nothing:"$'\n'"$output"
}
# shellcheck disable=SC2016 # these expand in the container
run_example java "$MAVEN_IMAGE" '
  keytool -importcert -noprompt -cacerts -storepass changeit -alias kind -file /config/ca.crt 2>/dev/null
  for copy in shown shared; do (
    cd $copy && cp ../pom.xml . && mkdir -p src/main/java && mv Example.java src/main/java/
    '"$MAVEN_BUILD"'
  ) done
  example() { java -cp "target/classes:$(cat classpath)" Example; }'
run_example python "$PYTHON_IMAGE" "
  pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON'
  $trust
  example() { python example.py; }"
run_example go "$GO_IMAGE" "
  for copy in shown shared; do (
    cd \$copy && go mod init example 2>/dev/null
    go get github.com/twmb/franz-go@$FRANZ_GO github.com/twmb/franz-go/pkg/sr@$FRANZ_GO_SR github.com/twmb/avro@$TWMB_AVRO
    go mod tidy && go vet . && go build -o example .
  ) done
  $trust
  example() { ./example; }"
run_example node "$NODE_IMAGE" "
  npm install --loglevel=error --no-audit --no-fund @confluentinc/kafka-javascript@$CONFLUENT_KAFKA_JAVASCRIPT \
    @confluentinc/schemaregistry@$CONFLUENT_SCHEMAREGISTRY_JAVASCRIPT >/dev/null
  $trust && export NODE_EXTRA_CA_CERTS=/config/ca.crt
  example() { node example.js; }"

log "Reading back what the examples wrote"
# Prints each message as its partition, its order's ID and its value, which
# is null for a delete, decoded with the registry's schemas as a consumer's
# deserializer does.
cat >"$work/read.py" <<'PYTHON'
import json, os, sys
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

user, password, topic = os.environ["KAFKA_USERNAME"], os.environ["KAFKA_PASSWORD"], os.environ["TOPIC"]
registry = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"], "basic.auth.user.info": f"{user}:{password}", "ssl.ca.location": "/config/ca.crt"})
decode = AvroDeserializer(registry)
consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "security.protocol": "SASL_SSL", "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": user, "sasl.password": password, "ssl.ca.location": "/config/ca.crt", "group.id": "unused", "enable.auto.commit": False,
})
left = {}
for partition in consumer.list_topics(topic, timeout=30).topics[topic].partitions:
    low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=30)
    if high > low:
        left[partition] = high
consumer.assign([TopicPartition(topic, partition, 0) for partition in left])
while left:
    message = consumer.poll(30)
    if message is None or message.error():
        sys.exit(f"could not read {topic}: {message and message.error()}")
    key = decode(message.key(), SerializationContext(topic, MessageField.KEY))
    value = decode(message.value(), SerializationContext(topic, MessageField.VALUE))
    print("READ", message.partition(), key["order_id"], json.dumps(value, sort_keys=True))
    if message.offset() + 1 >= left[message.partition()]:
        del left[message.partition()]
PYTHON
read_topic() {
  local output
  output=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=$admin_user" \
    -e "KAFKA_PASSWORD=$admin_password" -e "SCHEMA_REGISTRY_URL=https://$REGISTRY_HOST" -e "TOPIC=$1" "$PYTHON_IMAGE" sh -c \
    "pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON' && python /config/read.py" 2>&1) ||
    die "could not read $1:"$'\n'"$output"
  sed -n 's/^READ //p' <<<"$output"
}
# As the doc has them: each language's order, then its delete.
messages=$(read_topic "$shown" | cut -d' ' -f2-)
want=$(for _ in "${languages[@]}"; do
  echo '1042 {"customer": "Ada", "order_id": 1042, "total_cents": 2599}'
  echo '1042 null'
done)
[[ $messages == "$want" ]] || die "topic $shown holds:"$'\n'"$messages"$'\n'"want:"$'\n'"$want"
for topic in "$shown" "$shared"; do
  for part in key value; do
    versions=$(registry "/subjects/$topic-$part/versions")
    [[ $versions == "[1]" ]] || die "$topic-$part has versions $versions, want one that all examples share"
  done
done

# The same orders from every language: two messages each, all of an order's
# on one partition, and the orders spread over several.
messages=$(read_topic "$shared")
count=$(grep -c . <<<"$messages")
((count == orders * 2 * ${#languages[@]})) || die "topic $shared holds $count messages, want $((orders * 2 * ${#languages[@]}))"
split=$(cut -d' ' -f1,2 <<<"$messages" | sort -u | awk '{ on[$2] = on[$2] " " $1; n[$2]++ } END { for (o in n) if (n[o] > 1) print "order " o " is on partitions" on[o] }')
[[ -z $split ]] || die "the languages sent one key to several partitions:"$'\n'"$split"
used=$(cut -d' ' -f1 <<<"$messages" | sort -u | wc -l | tr -d ' ')
# Which partitions they reach depends on their schema's ID, which is part of
# the key, so some IDs leave one of the three empty.
((used > 1)) || die "the $orders orders are all on one partition, which proves nothing about the languages"

left=$(delete_test_subjects)
[[ -z $left ]] || die "the registry keeps the test's subjects: $left"
log "Custom source examples test passed: the Java, Python, Go and Node.js examples write and delete as a custom source of customer $customer, each key on one partition"
