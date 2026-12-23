#!/usr/bin/env bash
# Tests the examples of site/content/docs/reading-sources.md on kind: each
# language's program, taken from the doc as it is written, reads a Postgres
# source's topic, then a custom source's, as a consumer group from outside
# the cluster with the customer's credentials, decoding each message with
# its schema from the registry gateway, until Ctrl-C stops it. The Postgres
# source streams a table of the test's own from the stand-in database
# (deploy/base/source-postgres), whose value schema refers to the row's and
# Debezium's records by registry references, with a negative decimal among
# its copied rows; then a row is inserted, updated and deleted, a column
# added, which gives the value schema a new version, and the table
# truncated. The custom source's topic holds what the custom sources doc's
# Python example writes. Each program must print every change with its
# decimals as digits, the deletes and the truncate, stop cleanly, and leave
# its group with its offsets committed. The
# examples run unchanged: their containers trust the local CA, as customers'
# machines trust the public authorities that issue production certificates.
# Usage: hack/reading-sources-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer
doc="$ROOT/site/content/docs/reading-sources.md"
run=$RANDOM
id=$(random_string a-z0-9 6)
postgres_source="reading-$run"
postgres_password=$(random_string A-Za-z0-9 32)
table="reading_$id"
postgres_topic="$postgres_source.public.$table"
custom_source="reading-custom-$run"
custom_topic="reading-custom-$run"
marker="reading-$id"
languages=(java python go node)
work=$(mktemp -d)

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$postgres_source" -id "$id" "$@"; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" --command-config /config/client.properties "${@:2}"; }
# Calls the registry itself, in its pod.
registry() { kubectl -n "$namespace" exec deploy/changeport-registry -- curl -sf -m 10 "http://localhost:8080/apis/ccompat/v7$1" "${@:2}"; }
cleanup() {
  local language part
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  (($? == 0)) || keep_source_diagnostics "$namespace" "$postgres_source"
  for language in "${languages[@]}"; do
    docker rm -f "reading-$language-$run" >/dev/null 2>&1 || true
  done
  delete_source_subjects "$namespace" "$postgres_source"
  for part in key value; do
    registry "/subjects/$custom_topic-$part" -X DELETE >/dev/null 2>&1 || true
    registry "/subjects/$custom_topic-$part?permanent=true" -X DELETE >/dev/null 2>&1 || true
  done
  kubectl -n "$namespace" delete postgressource "$postgres_source" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete customsource "$custom_source" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "public.$table" | pg >/dev/null 2>&1 || true
  pg -c "DROP TABLE IF EXISTS $table" >/dev/null 2>&1 || true
  # The customer's user may delete the topics once Strimzi lifts the
  # sources' deny rules.
  for topic in "$postgres_topic" "$custom_topic"; do
    for _ in $(seq 20); do
      kafka kafka-topics.sh --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  done
  for language in "${languages[@]}"; do
    kafka kafka-consumer-groups.sh --delete --group "example-avro-$language" >/dev/null 2>&1 || true
  done
  rm -rf "$work"
}
trap cleanup EXIT

prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")
username=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$work/client.properties")
password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$work/client.properties")

log "Reading sources test for customer $customer: Postgres source $postgres_source and custom source $custom_source"
pg -c "CREATE TABLE $table (id bigint PRIMARY KEY, amount numeric(10, 2) NOT NULL, note text NOT NULL, ratio numeric);
  INSERT INTO $table VALUES (1, -3.05, '$marker-copied', 0.25)"
cdcsql -step role -password "$postgres_password" | pg
cdcsql -step tables -tables "public.$table" | pg
create_source_as_console "$namespace" "$postgres_source" "$id" "$postgres_password" "public.$table" 3600000
kafka kafka-topics.sh --create --topic "$custom_topic" --partitions 3 >/dev/null
kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $custom_source, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: [$custom_topic]}
SOURCE
wait_source_streaming "$namespace" "$postgres_source"
kubectl -n "$namespace" wait --for=condition=Ready "customsource/$custom_source" --timeout=3m >/dev/null ||
  die "source $custom_source is not ready: $(kubectl -n "$namespace" get customsource "$custom_source" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}')"
kubectl -n "$namespace" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
prepare_registry_client "$customer" "$work"

log "Changing a row of $table, and writing an order as $custom_source"
pg -c "INSERT INTO $table VALUES (2, 12.34, '$marker-inserted')"
pg -c "UPDATE $table SET amount = 6.50, note = '$marker-updated' WHERE id = 2"
pg -c "DELETE FROM $table WHERE id = 2"
pg -c "ALTER TABLE $table ADD COLUMN extra text NOT NULL DEFAULT '$marker-extra'"
pg -c "INSERT INTO $table VALUES (3, 7.00, '$marker-altered')"
pg -c "TRUNCATE $table"
custom_password=$(kubectl -n "$namespace" get secret "source-$custom_source" -o jsonpath='{.data.password}' | base64 -d)
[[ -n $custom_password ]] || die "source $custom_source's user has no password"
wait_registry_sign_in "source-$custom_source" "$custom_password"
mkdir -p "$work/writer"
doc_example "$ROOT/site/content/docs/custom-sources.md" "### Python" python >"$work/writer/example.py"
if ! output=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=source-$custom_source" \
  -e "KAFKA_PASSWORD=$custom_password" -e "SCHEMA_REGISTRY_URL=https://$REGISTRY_HOST" -e "TOPIC=$custom_topic" -v "$work/writer:/writer:ro" \
  "$PYTHON_IMAGE" sh -c "pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON'
    $TRUST_LOCAL_CA && python /writer/example.py" 2>&1); then
  die "the custom sources doc's Python example could not write to $custom_topic:"$'\n'"$output"
fi

# Takes each language's example from the doc, and Java the customer's
# client.properties, which it reads as it is.
declare -A file=([java]=Read.java [python]=read.py [go]=read.go [node]=read.js)
declare -A heading=([java]=Java [python]=Python [go]=Go [node]=Node.js)
declare -A syntax=([java]=java [python]=python [go]=go [node]=js)
for language in "${languages[@]}"; do
  mkdir -p "$work/$language"
  doc_example "$doc" "### ${heading[$language]}" "${syntax[$language]}" >"$work/$language/${file[$language]}"
  [[ -s $work/$language/${file[$language]} ]] || die "the doc has no ${heading[$language]} example"
done
cp "$work/client.properties" "$work/java/client.properties"
cat >"$work/java/pom.xml" <<POM
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>test</groupId>
  <artifactId>read</artifactId>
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

# Prints an example's output with each message on a line of its own, as
# Node.js prints an object over several.
# Usage: messages <file>
messages() {
  awk '/^[a-z]+ (consumed|stopped)/ { if (line != "") print line; line = $0; next } { line = line " " $0 } END { print line }' "$1"
}

# Reads a topic with a language's example in its container until Ctrl-C,
# once it has printed a line matching each extended regular expression, and
# checks that it stopped cleanly and left its group with its offsets
# committed: the group has no member, and its offset on each partition that
# has messages is past the last one, or with markers, the transaction marker
# after it.
# Usage: read_topic <language> <topic> <markers|no-markers> <command> <regex>...
read_topic() {
  local language=$1 topic=$2 markers=$3 command=$4 output="$work/$1-$2.log" running status=0 text missing
  shift 4
  # The example takes the shell's place, so that the signal reaches it.
  docker exec -e "TOPIC=$topic" "reading-$language-$run" bash -c "echo \$\$ >/tmp/example.pid && cd /app && exec $command" >"$output" 2>&1 &
  running=$!
  for _ in $(seq 120); do
    missing=""
    for text in "$@"; do
      messages "$output" | grep -E -- "$text" >/dev/null || missing=$text
    done
    [[ -z $missing ]] && break
    kill -0 "$running" 2>/dev/null || break
    sleep 2
  done
  [[ -z $missing ]] || die "the doc's $language example printed nothing like \"$missing\" from $topic:"$'\n'"$(tail -c 6000 "$output")"
  # It commits what it processed right after printing it.
  sleep 2
  docker exec "reading-$language-$run" bash -c 'kill -INT "$(cat /tmp/example.pid)"'
  for _ in $(seq 30); do
    kill -0 "$running" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$running" 2>/dev/null; then
    die "the doc's $language example still runs 30 seconds after Ctrl-C:"$'\n'"$(tail -c 3000 "$output")"
  fi
  wait "$running" || status=$?
  # A JVM stopped by a signal says so in its status, however cleanly.
  [[ $status == 0 || ($language == java && $status == 130) ]] ||
    die "the doc's $language example ended with status $status on Ctrl-C:"$'\n'"$(tail -c 3000 "$output")"
  grep -qx "$language stopped" "$output" || die "the doc's $language example did not stop cleanly on Ctrl-C:"$'\n'"$(tail -c 3000 "$output")"
  kafka kafka-consumer-groups.sh --describe --group "example-avro-$language" >"$output.group" 2>&1 || true
  awk -v topic="$topic" -v slack="$([[ $markers == markers ]] && echo 1 || echo 0)" \
    '$2 == topic && $5 > 0 { partitions++; if ($4 ~ /^[0-9]+$/ && $4 >= $5 - slack && $7 == "-") done++ }
    END { exit !(partitions > 0 && done == partitions) }' "$output.group" ||
    die "the doc's $language example did not commit $topic past its messages, or is still in its group:"$'\n'"$(cat "$output.group")"
}

# Builds a language's example in a container of its own, which trusts the
# local CA from then on, as TRUST_LOCAL_CA and NODE_EXTRA_CA_CERTS say,
# then reads the Postgres source's topic and the custom source's with it.
# Each prints a key and a value per message, null or None for a delete's
# tombstone and a truncate's key. The copied row's negative decimal, the
# changed row's decimals, the unconstrained numeric's scale, the row written
# after the new column, and the order's fields must come out as written.
# Usage: run <language> <image> <setup> <command>
run() {
  local language=$1 container="reading-$1-$run" output
  log "Running the doc's ${heading[$language]} example"
  docker run -d --name "$container" "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=$username" \
    -e "KAFKA_PASSWORD=$password" -e KAFKA_CLIENT_RACK=zone-a -e "SCHEMA_REGISTRY_URL=https://$REGISTRY_HOST" -e PYTHONUNBUFFERED=1 \
    -e SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt -e NODE_EXTRA_CA_CERTS=/config/ca.crt \
    -v "$work/$language:/example:ro" --entrypoint sleep "$2" infinity >/dev/null
  if ! output=$(docker exec "$container" bash -ec "cp -R /example /app && cd /app
    $3" 2>&1); then
    die "the doc's ${heading[$language]} example did not build:"$'\n'"$output"
  fi
  read_topic "$language" "$postgres_topic" markers "$4" "$marker-copied.*-3\\.05|-3\\.05.*$marker-copied" \
    "$marker-inserted" "12\\.34" "$marker-updated" "6\\.50" "$marker-altered.*$marker-extra|$marker-extra.*$marker-altered" \
    "^$language consumed: (null|None) .*\\bop\\b[\"']?: ?[\"']t[\"']"
  grep -Eq "^$language consumed: .*\\b2n?\\b.* (null|None)$" "$work/$language-$postgres_topic.log" ||
    die "the doc's $language example printed no tombstone for the deleted row of $postgres_topic"
  grep -Eq "$marker-copied.*\\bscale\\b[\"']?[:=] ?2\\b" <(messages "$work/$language-$postgres_topic.log") ||
    die "the doc's $language example printed no scale for the unconstrained numeric of $postgres_topic"
  read_topic "$language" "$custom_topic" no-markers "$4" "Ada" "2599"
  grep -Eq "^$language consumed: .*\\b1042n?\\b.* (null|None)$" "$work/$language-$custom_topic.log" ||
    die "the doc's $language example printed no delete of order 1042 from $custom_topic"
  docker rm -f "$container" >/dev/null
}
# shellcheck disable=SC2016 # these expand in the container
run java "$MAVEN_IMAGE" '
  keytool -importcert -noprompt -cacerts -storepass changeit -alias kind -file /config/ca.crt 2>/dev/null
  mkdir -p src/main/java && mv Read.java src/main/java/
  '"$MAVEN_BUILD" 'java -cp "target/classes:$(cat classpath)" Read'
run python "$PYTHON_IMAGE" "
  pip install -q --root-user-action=ignore --disable-pip-version-check 'confluent-kafka[avro]==$CONFLUENT_KAFKA_PYTHON'
  $TRUST_LOCAL_CA" "python read.py"
# The modules are those go get names in the doc, without go mod tidy to add
# what it may lack.
run go "$GO_IMAGE" "
  go mod init example 2>/dev/null
  go get github.com/twmb/franz-go/pkg/kgo@$FRANZ_GO github.com/twmb/franz-go/pkg/sasl/scram@$FRANZ_GO \
    github.com/twmb/franz-go/pkg/sr@$FRANZ_GO_SR github.com/twmb/avro@$TWMB_AVRO
  go vet read.go && go build -o read read.go
  $TRUST_LOCAL_CA" ./read
run node "$NODE_IMAGE" "
  npm install --loglevel=error --no-audit --no-fund @confluentinc/kafka-javascript@$CONFLUENT_KAFKA_JAVASCRIPT \
    @confluentinc/schemaregistry@$CONFLUENT_SCHEMAREGISTRY_JAVASCRIPT avsc@$AVSC >/dev/null
  $TRUST_LOCAL_CA" "node read.js"

log "Reading sources test passed: the Java, Python, Go and Node.js examples read and decode a Postgres source's topic and a custom source's, and stop cleanly, on customer $customer's cluster"
