#!/usr/bin/env bash
# Tests what Changeport tells a customer about their tables' schema changes
# (docs/cdc.md, "Schema changes"), end to end on kind, against the Postgres
# that stands in for a customer's database: a source's table changes its
# columns and then its key, one ALTER TABLE and one row at a time, and two
# changes land between two of the controller's looks. Each new version of the
# table's schemas is on the timeline in order, within two minutes of its row;
# those that can hurt consumers are kept in the source's status, with their
# severity; the breaking change raises PostgresSourceSchemaChangeBreaking,
# which the customer can turn off; acknowledged, as the console does, the
# changes no longer alert; and a provisioner restart repeats nothing. A
# Java consumer with classes generated from the table's schemas, read
# through Confluent's deserializer, measures what a decimal's new scale does
# to apps on either schema (site/content/docs/postgres.md).
# Usage: hack/cdc-schema-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-21@sha256:6fdc855a6ed81d288ca7ca37ac6ff5e9308b612485c0801d70b25a858c83d237
CONFLUENT_SERIALIZER=8.3.3
AVRO=1.12.1

customer=${1:-demo}
namespace=customer-$customer
source_name="schema-$RANDOM"
id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
table="schema_$id"
topic="$source_name.public.$table"
console="system:serviceaccount:changeport:changeport-console"
work=$(mktemp -d)

ensure_kubectl
# Runs SQL on the stand-in database as its owner, as the customer runs ours.
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$id" "$@"; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Calls the schema registry's Confluent-compatible API from the Connect worker.
registry() {
  kubectl -n "$namespace" exec changeport-connect-connect-0 -- curl -sf "http://changeport-registry:8080/apis/ccompat/v7$1" "${@:2}" 2>/dev/null
}
# Prints the table's status, as the source controller keeps it.
table_status() {
  kubectl -n "$namespace" get postgressource "$source_name" -o json | jq --arg table "$table" '.status.tables[] | select(.name == $table)'
}
# Prints the table's schema.changed events on the timeline, oldest first, one
# JSON object a line.
events() {
  local query
  query=$(jq -rn --arg tenant "$customer" --arg topic "$topic" '"tenant:\($tenant | @json) kind:\"schema.changed\" topic:\($topic | @json) | sort by (_time)" | @uri')
  kubectl get --raw "/api/v1/namespaces/metrics/services/victoria-logs:http/proxy/select/logsql/query?query=$query"
}
# Changes the table, then inserts a row, the source handling it with the
# table's new columns.
change() { pg -c "$1" -c "$2" >/dev/null; }
# Waits up to 2 minutes until the topic holds count rows, as a consumer reads
# them, and sets offsets to theirs: the source writes the topic in
# transactions, whose markers take offsets too. It reads the one partition
# directly, which leaves no consumer group behind.
offsets=()
wait_rows() {
  local count=$1 read
  read=$(kafka kafka-console-consumer.sh --command-config /config/client.properties --topic "$topic" --partition 0 --offset earliest \
    --isolation-level read_committed --max-messages "$count" --timeout-ms 120000 \
    --formatter-property print.offset=true --formatter-property print.value=false 2>/dev/null) || true
  read -r -a offsets <<<"$(sed -nE 's/^Offset:([0-9]+).*/\1/p' <<<"$read" | paste -sd ' ' -)"
  ((${#offsets[@]} == count)) || die "the topic $topic holds ${#offsets[@]} rows after 2 minutes, not $count"
}
# Waits up to 2 minutes, from when its row landed, until the table's value
# and key schemas are at the versions given, and its events number count.
wait_versions() {
  local value=$1 key=$2 count=$3 got="" seen=0
  for _ in $(seq 60); do
    got=$(table_status | jq -r '"\(.schemaVersions.value // 0) \(.schemaVersions.key // 0)"')
    seen=$(events | grep -c . || true)
    [[ $got == "$value $key" && $seen -ge $count ]] && break
    sleep 2
  done
  [[ $got == "$value $key" ]] || die "the table's schemas are at versions $got after 2 minutes, not $value $key"
  [[ $seen -eq $count ]] || die "the timeline has $seen schema changes of $table, not $count:"$'\n'"$(events)"
}
# Prints the severities of the changes kept in the table's status, in order.
kept() { table_status | jq -r '[.schemaChanges[]? | "\(.part | ascii_downcase) \(.version) \(.severity)"] | join(", ")'; }
# Changes the customer's alert settings as the console does, as its service
# account: it replaces them, as read, with its change merged into their spec.
set_alerts() {
  kubectl -n "$namespace" get alertsettings alerts -o json | jq --argjson change "$1" '.spec *= $change' |
    kubectl replace --as "$console" -f - >/dev/null
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  (($? == 0)) || keep_source_diagnostics "$namespace" "$source_name"
  if [[ -n ${PROVISIONER_STOPPED:-} ]]; then
    kubectl -n changeport scale deployment/changeport-provisioner --replicas="$provisioner_replicas" >/dev/null 2>&1 || true
    kubectl -n changeport rollout status deployment/changeport-provisioner --timeout=5m >/dev/null 2>&1 || true
  fi
  if [[ -n ${CREATED_SETTINGS:-} ]]; then
    kubectl -n "$namespace" delete alertsettings alerts --ignore-not-found >/dev/null 2>&1 || true
  elif [[ -n ${SCHEMA_CHANGE_ALERT:-} ]]; then
    set_alerts "{\"sourceSchemaChange\":$SCHEMA_CHANGE_ALERT}" 2>/dev/null || true
  fi
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "public.$table" | pg >/dev/null 2>&1 || true
  pg -c "DROP TABLE IF EXISTS $table" >/dev/null 2>&1 || true
  if [[ -n ${bootstrap:-} ]]; then
    for _ in $(seq 20); do
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  fi
  local subject
  for subject in $(registry /subjects | tr -d '[]"' | tr ',' '\n' | grep -E "(^|[.])(${source_name}|${source_name//-/_})[.-]"); do
    registry "/subjects/$subject" -X DELETE >/dev/null || true
    registry "/subjects/$subject?permanent=true" -X DELETE >/dev/null || true
  done
  rm -rf "$work"
}
trap cleanup EXIT

log "Schema change test for customer $customer: source $source_name, table $table"
if [[ -n $(kubectl -n "$namespace" get alertsettings alerts -o name 2>/dev/null) ]]; then
  SCHEMA_CHANGE_ALERT=$(kubectl -n "$namespace" get alertsettings alerts -o json | jq -c '.spec.sourceSchemaChange // {"enabled":true}')
  set_alerts '{"sourceSchemaChange":{"enabled":true}}'
else
  kubectl create --as "$console" -f - >/dev/null <<SETTINGS
apiVersion: changeport.io/v1alpha1
kind: AlertSettings
metadata:
  name: alerts
  namespace: $namespace
spec: {}
SETTINGS
  CREATED_SETTINGS=1
fi
pg -c "CREATE TABLE $table (id bigint PRIMARY KEY, name text NOT NULL, qty integer NOT NULL,
  price numeric(12, 2) NOT NULL, region text NOT NULL DEFAULT 'eu')"
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "public.$table" | pg
create_source_as_console "$namespace" "$source_name" "$id" "$password" "public.$table" 3600000
wait_source_streaming "$namespace" "$source_name"
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")

log "The table's first schemas are its baseline, with no changes"
row() { echo "INSERT INTO $table (id, name, qty, price) VALUES ($1, 'step-$1', $1, 6.50)"; }
change "SELECT 1" "$(row 0)"
wait_rows 1
wait_versions 1 1 0
[[ -z $(kept) ]] || die "the table's baseline keeps changes: $(kept)"

log "A column added is on the timeline, and kept nowhere else"
change "ALTER TABLE $table ADD COLUMN note text" "$(row 1)"
wait_rows 2
wait_versions 2 1 1
events | tail -1 | jq -e '._msg | contains("column note was added. Consumers on either schema read every message.")' >/dev/null ||
  die "the added column's event says: $(events | tail -1)"
[[ -z $(kept) ]] || die "the table keeps a safe change: $(kept)"

log "A column widened to bigint breaks consumers on the previous schema, and alerts within 3 minutes"
breaking=$(date +%s)
change "ALTER TABLE $table ALTER COLUMN qty TYPE bigint" "$(row 2)"
wait_rows 3
wait_versions 3 1 2
[[ $(kept) == "value 3 Breaking" ]] || die "the table keeps $(kept), not the breaking change"
check_alerts "$customer" "$source_name" PostgresSourceSchemaChangeBreaking
(($(date +%s) - breaking <= 180)) || die "the alert fired $(($(date +%s) - breaking)) seconds after the breaking change, not within 3 minutes"

log "Two changes between two looks: each is on the timeline, in order"
# The provisioner is stopped meanwhile, so that it reads both versions in
# one look. Each ALTER waits for the row before it to land: the source reads
# a table's columns when it handles a row, and would otherwise register one
# version with both changes.
provisioner_replicas=$(kubectl -n changeport get deployment changeport-provisioner -o jsonpath='{.spec.replicas}')
kubectl -n changeport scale deployment/changeport-provisioner --replicas=0 >/dev/null
PROVISIONER_STOPPED=1
kubectl -n changeport wait --for=delete pod -l app.kubernetes.io/name=changeport-provisioner --timeout=3m >/dev/null
change "ALTER TABLE $table ALTER COLUMN price TYPE numeric(12, 4)" "$(row 3)"
wait_rows 4
change "ALTER TABLE $table ALTER COLUMN name DROP NOT NULL" "$(row 4)"
wait_rows 5
kubectl -n changeport scale deployment/changeport-provisioner --replicas="$provisioner_replicas" >/dev/null
PROVISIONER_STOPPED=""
kubectl -n changeport rollout status deployment/changeport-provisioner --timeout=5m >/dev/null
wait_versions 5 1 4
if ! events | tail -2 | head -1 | jq -e '._msg | contains("column price went from decimal(12,2) to decimal(12,4)")' >/dev/null ||
  ! events | tail -1 | jq -e '._msg | contains("column name now allows null")' >/dev/null; then
  die "the scale change and the null are not on the timeline in order:"$'\n'"$(events)"
fi
[[ $(kept) == "value 3 Breaking, value 4 Dangerous, value 5 Caution" ]] || die "the table keeps $(kept)"

log "A new primary key is dangerous"
change "ALTER TABLE $table DROP CONSTRAINT ${table}_pkey, ADD PRIMARY KEY (id, region)" "$(row 5)"
wait_rows 6
# Its columns are as they were, so its rows' schema has no new version.
wait_versions 5 2 5
events | tail -1 | jq -e --arg table "public.$table" '._msg | startswith("The key of table \($table) of source ")' >/dev/null ||
  die "the key's event says: $(events | tail -1)"
[[ $(kept) == "value 3 Breaking, value 4 Dangerous, value 5 Caution, key 2 Dangerous" ]] || die "the table keeps $(kept)"

log "Java consumers with classes generated from either schema read the decimal of the other's messages"
prepare_registry_client "$customer" "$work"
username=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$work/client.properties")
kafka_password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$work/client.properties")
# An app built on value version 3, before the scale change, reads step 3's
# message; one built on version 4 reads step 2's.
for app in 3:3 4:2; do
  version=${app%:*} offset=${offsets[${app#*:}]} dir="$work/app-$version"
  mkdir -p "$dir/src/main/avro" "$dir/src/main/imports" "$dir/src/main/java"
  envelope=$(registry "/subjects/$topic-value/versions/$version") || die "the registry has no version $version of $topic-value"
  jq -r .schema <<<"$envelope" >"$dir/src/main/avro/Envelope.avsc"
  # The schemas it refers to, its rows' and Debezium's own, each without
  # references of its own, which the classes are generated with.
  imports=""
  while read -r subject reference_version; do
    reference=$(registry "/subjects/$subject/versions/$reference_version") || die "the registry has no version $reference_version of $subject"
    [[ $(jq '.references // [] | length' <<<"$reference") == 0 ]] || die "$subject refers to other schemas: $reference"
    jq -r .schema <<<"$reference" >"$dir/src/main/imports/$subject.avsc"
    imports+="<import>\${project.basedir}/src/main/imports/$subject.avsc</import>"
  done < <(jq -r '.references[] | "\(.subject) \(.version)"' <<<"$envelope")
  echo "$offset" >"$dir/offset"
  cat >"$dir/pom.xml" <<POM
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>test</groupId>
  <artifactId>schema-reader</artifactId>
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
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.avro</groupId>
        <artifactId>avro-maven-plugin</artifactId>
        <version>$AVRO</version>
        <executions>
          <execution>
            <phase>generate-sources</phase>
            <goals><goal>schema</goal></goals>
            <configuration>
              <imports>$imports</imports>
              <enableDecimalLogicalType>true</enableDecimalLogicalType>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
POM
  cat >"$dir/src/main/java/Reader.java" <<'JAVA'
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

// Reads one message of a source's topic as a customer's app would, with the
// classes generated from the table's schema, and prints its price.
public class Reader {
  public static void main(String[] args) throws Exception {
    Properties config = new Properties();
    try (var in = new FileInputStream("/config/client.properties")) {
      config.load(in);
    }
    config.put("key.deserializer", ByteArrayDeserializer.class.getName());
    config.put("value.deserializer", KafkaAvroDeserializer.class.getName());
    config.put("specific.avro.reader", "true");
    config.put("schema.registry.url", System.getenv("REGISTRY"));
    config.put("basic.auth.credentials.source", "USER_INFO");
    config.put("basic.auth.user.info", System.getenv("KAFKA_USERNAME") + ":" + System.getenv("KAFKA_PASSWORD"));
    config.put("schema.registry.ssl.truststore.type", "PEM");
    config.put("schema.registry.ssl.truststore.location", "/config/ca.crt");
    config.put("enable.auto.commit", "false");
    var partition = new TopicPartition(System.getenv("TOPIC"), 0);
    try (var consumer = new KafkaConsumer<byte[], Object>(config)) {
      consumer.assign(List.of(partition));
      consumer.seek(partition, Long.parseLong(Files.readString(Path.of("offset")).strip()));
      for (int i = 0; i < 30; i++) {
        for (ConsumerRecord<byte[], Object> record : consumer.poll(Duration.ofSeconds(2))) {
          var after = (GenericRecord) ((GenericRecord) record.value()).get("after");
          var generated = after instanceof org.apache.avro.specific.SpecificRecord ? "generated" : "generic";
          System.out.println("READ " + generated + " " + after.get("name") + " " + after.get("price"));
          return;
        }
      }
      throw new IllegalStateException("no message");
    }
  }
}
JAVA
done
read=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" \
  -e "REGISTRY=https://$REGISTRY_HOST" -e "KAFKA_USERNAME=$username" -e "KAFKA_PASSWORD=$kafka_password" -e "TOPIC=$topic" \
  "$MAVEN_IMAGE" bash -c 'set -eo pipefail
    for version in 3 4; do
      cp -R /config/app-$version /tmp/app && cd /tmp/app
      mvn -q -B dependency:build-classpath -Dmdep.outputFile=classpath compile
      java -cp "target/classes:$(cat classpath)" Reader | sed "s/^READ /READ $version /"
      cd / && rm -rf /tmp/app
    done' 2>&1) || die "the Java consumers failed:"$'\n'"$read"
# Avro applies the scale of the classes' schema to the integer the message
# holds: 6.5000 is 65000, and 6.50 650 (site/content/docs/postgres.md).
if ! grep -qx "READ 3 generated step-3 650.00" <<<"$read" || ! grep -qx "READ 4 generated step-2 0.0650" <<<"$read"; then
  die "the Java consumers read the other schema's decimals differently than the docs say:"$'\n'"$read"
fi

log "The customer turns the alert off, and it stops; back on, it fires again"
set_alerts '{"sourceSchemaChange":{"enabled":false}}'
check_alerts "$customer" "$source_name" ""
set_alerts '{"sourceSchemaChange":{"enabled":true}}'
check_alerts "$customer" "$source_name" PostgresSourceSchemaChangeBreaking

log "Acknowledged as the console does, the changes stay kept, and no longer alert"
# The console appends to the source's annotation, with an optimistic lock,
# as admin user_e2e; the controller moves each into the status.
acknowledgements=$(table_status | jq -c --arg at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  '. as $t | [$t.schemaChanges[] | {schema: $t.schema, name: $t.name, part, version, by: "user_e2e", at: $at}]')
# A status write in between conflicts, as for the console, which tries again.
for attempt in 1 2 3; do
  resource_version=$(kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath='{.metadata.resourceVersion}')
  kubectl -n "$namespace" patch postgressource "$source_name" --as "$console" --type merge -p "$(jq -cn \
    --arg rv "$resource_version" --arg value "$acknowledgements" \
    '{metadata: {resourceVersion: $rv, annotations: {"changeport.io/schema-changes-acknowledged": $value}}}')" >/dev/null && break
  ((attempt < 3)) || die "the acknowledgements conflicted with the source three times"
done
for _ in $(seq 60); do
  [[ $(table_status | jq -r '[.schemaChanges[] | .acknowledgedBy == "user_e2e"] | all') == true ]] &&
    [[ -z $(kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath='{.metadata.annotations.changeport\.io/schema-changes-acknowledged}') ]] &&
    break
  sleep 2
done
[[ $(table_status | jq -r '[.schemaChanges[] | .acknowledgedBy == "user_e2e"] | all') == true ]] ||
  die "the acknowledgements are not in the status after 2 minutes: $(table_status | jq -c .schemaChanges)"
[[ $(kept) == "value 3 Breaking, value 4 Dangerous, value 5 Caution, key 2 Dangerous" ]] || die "the table keeps $(kept) once acknowledged"
check_alerts "$customer" "$source_name" ""

log "A provisioner restart repeats no change"
before_events=$(events | jq -r .id | sort | paste -sd ' ' -)
before_status=$(table_status | jq -c '{schemaVersions, schemaChanges}')
kubectl -n changeport rollout restart deployment/changeport-provisioner >/dev/null
kubectl -n changeport rollout status deployment/changeport-provisioner --timeout=5m >/dev/null
# The old provisioner is gone once the rollout is done, so a slot read after
# it is the new one's, which reads the source's schemas in its first look,
# as it has not read them yet; its events reach the timeline within seconds.
restarted=$(date -u +%Y-%m-%dT%H:%M:%SZ)
for _ in $(seq 90); do
  [[ $(kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath='{.status.slot.checkedAt}') > "$restarted" ]] && break
  sleep 2
done
[[ $(kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath='{.status.slot.checkedAt}') > "$restarted" ]] ||
  die "the restarted provisioner has not looked at source $source_name after 3 minutes"
sleep 15
[[ $(events | jq -r .id | sort | paste -sd ' ' -) == "$before_events" ]] ||
  die "the timeline's schema changes of $table changed with the restart:"$'\n'"$(events)"
[[ $(table_status | jq -c '{schemaVersions, schemaChanges}') == "$before_status" ]] ||
  die "the table's status changed with the restart: $(table_status | jq -c '{schemaVersions, schemaChanges}')"
log "Schema change test passed: source $source_name's table changes were on the timeline and in its status, alerted while unacknowledged, and stayed once across a restart"
