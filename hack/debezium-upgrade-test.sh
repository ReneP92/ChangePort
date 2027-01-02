#!/usr/bin/env bash
# Checks, end to end on kind, that the Kafka Connect image of the working
# tree (images/connect), with its Debezium and Apicurio, writes schemas that
# consumers of the image at a base commit can read, and the other way round
# (docs/runbook.md, "Upgrading Debezium"). Every source topic's envelope
# refers to Debezium's own records, io.debezium.connector.postgresql.Source
# and event.block, which change only with the image, and then for every
# source of every customer at once, as do how it maps each Postgres type and
# key. A source of the demo customer, of a table with a column of each
# common type, streams on the base image, then on this one, as the
# provisioner rolls its Connect workers. The schemas each wrote a row with,
# its key and its envelope with the records that refers to, must stay
# compatible both ways and mean the same, and what changed is printed in
# plain words for customers. The base image is built on this one's Strimzi
# Kafka image, with this one's classes of ours, which the connectors'
# settings name, so that only Debezium and Apicurio differ.
# The base defaults to origin/main, fetched first; CI gives HEAD^1, the base
# branch of a pull request, or the commit before a squash merge's on main.
# SCHEMAS=dir keeps the schemas.
# Usage: hack/debezium-upgrade-test.sh [customer-id] [base] (default demo origin/main)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
base=${2:-origin/main}
namespace=customer-$customer
source_name="upgrade-$RANDOM"
id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
table="upgrade_$id"
# The table's columns, each named after its type; the first three its key.
columns=(bigint:bigint uuid:uuid text:text smallint:smallint integer:integer numeric:"numeric(10,2)" numeric_any:numeric numeric_array:"numeric(6,2)[]" real:real
  double_precision:"double precision" boolean:boolean varchar:"varchar(20)" char:"char(3)" money:money
  date:date time:time timetz:timetz timestamp:timestamp timestamptz:timestamptz interval:interval
  json:json jsonb:jsonb bytea:bytea inet:inet integer_array:"integer[]" text_array:"text[]")
topic="$source_name.public.$table"
work=$(mktemp -d)
schemas=${SCHEMAS:-$work/schemas}

ensure_kubectl
[[ $base != origin/main ]] || retry_network git fetch -q origin main
git rev-parse --verify -q "$base^{commit}" >/dev/null || die "no commit $base; fetch it first"
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$id" "$@"; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# Calls the schema registry's Confluent-compatible API from the Connect worker.
registry() {
  kubectl -n "$namespace" exec changeport-connect-connect-0 -- curl -sf "http://changeport-registry:8080/apis/ccompat/v7$1" "${@:2}" 2>/dev/null
}
# Prints the provisioner's argument that names the customers' Connect image.
connect_argument() {
  kubectl -n changeport get deployment changeport-provisioner -o json |
    jq -r '.spec.template.spec.containers[0].args[] | select(startswith("-connect-image="))'
}
# Gives customers the Connect image, through the provisioner.
set_connect_image() {
  kubectl -n changeport get deployment changeport-provisioner -o json |
    jq --arg argument "-connect-image=$1" '(.spec.template.spec.containers[0].args[] | select(startswith("-connect-image="))) |= $argument' |
    kubectl replace -f - >/dev/null
  kubectl -n changeport rollout status deployment/changeport-provisioner --timeout=5m >/dev/null
}
# Waits until the customer's Connect worker, which its first source brings,
# runs the image and is ready.
wait_connect_image() {
  local image=$1
  for _ in $(seq 150); do
    [[ $(kubectl -n "$namespace" get pod changeport-connect-connect-0 -o jsonpath='{.spec.containers[0].image}' 2>/dev/null) == "$image" ]] &&
      kubectl -n "$namespace" wait --for=condition=Ready pod/changeport-connect-connect-0 --timeout=5s >/dev/null 2>&1 && return
    sleep 4
  done
  die "customer $customer's Connect worker does not run $image after 10 minutes"
}
# Inserts a row and waits up to 2 minutes until the topic holds count rows,
# reading the one partition directly, which leaves no consumer group behind.
# Sets offset to the row's offset, which transaction markers keep from
# being count - 1.
row() {
  local count=$1 read
  pg -c "INSERT INTO $table (bigint, uuid, text) VALUES ($count, gen_random_uuid(), 'row-$count')" >/dev/null
  read=$(kafka kafka-console-consumer.sh --command-config /config/client.properties --topic "$topic" --partition 0 --offset earliest \
    --isolation-level read_committed --max-messages "$count" --timeout-ms 120000 \
    --formatter-property print.offset=true --formatter-property print.value=false 2>/dev/null) || true
  (($(grep -c '^Offset:' <<<"$read") == count)) || die "the topic $topic does not hold row $count after 2 minutes"
  offset=$(grep -o '^Offset:[0-9]*' <<<"$read" | tail -1 | cut -d: -f2)
}
# Prints the id of the schema the row at offset was written with, its key's
# (part key) or its value's (part value): the 4 bytes after the magic byte,
# as the converters write no headers.
schema_id() {
  local bytes
  bytes=$(kafka kafka-console-consumer.sh --command-config /config/client.properties --topic "$topic" --partition 0 --offset "$offset" \
    --isolation-level read_committed --max-messages 1 --timeout-ms 60000 \
    --formatter-property "print.$1=true" --formatter-property "print.$([[ $1 == key ]] && echo value || echo key)=false" 2>/dev/null |
    od -An -tu1 -N5 | xargs) || true
  read -r -a bytes <<<"$bytes"
  [[ ${#bytes[@]} == 5 && ${bytes[0]} == 0 ]] || die "the $1 of row $offset of $topic does not start with a schema id: ${bytes[*]}"
  echo $(((bytes[1] << 24) | (bytes[2] << 16) | (bytes[3] << 8) | bytes[4]))
}
# Saves the schemas that a registered schema refers to, and those they refer
# to, to dir/references/<subject>.avsc, and lists them in dir/references.txt,
# each after the ones it refers to.
save_references() {
  local dir=$1 registered=$2 subject version reference
  while read -r subject version; do
    [[ ! -e $dir/references/$subject.avsc ]] || continue
    reference=$(registry "/subjects/$subject/versions/$version") || die "the registry has no version $version of $subject"
    save_references "$dir" "$reference"
    jq -r .schema <<<"$reference" >"$dir/references/$subject.avsc"
    echo "$subject" >>"$dir/references.txt"
  done < <(jq -r '.references // [] | .[] | "\(.subject) \(.version)"' <<<"$registered")
}
# Saves the schemas the row at offset was written with: its key's to
# dir/key.avsc, its envelope to dir/envelope.avsc, and the schemas that
# refers to as save_references does.
save_schemas() {
  local dir=$1 key envelope
  mkdir -p "$dir/references"
  key=$(registry "/schemas/ids/$(schema_id key)") || die "the registry has no schema of row $offset's key"
  [[ $(jq '.references // [] | length' <<<"$key") == 0 ]] || die "row $offset's key refers to other schemas: $key"
  jq -r .schema <<<"$key" >"$dir/key.avsc"
  envelope=$(registry "/schemas/ids/$(schema_id value)") || die "the registry has no schema of row $offset's value"
  jq -r .schema <<<"$envelope" >"$dir/envelope.avsc"
  : >"$dir/references.txt"
  save_references "$dir" "$envelope"
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  (($? == 0)) || keep_source_diagnostics "$namespace" "$source_name"
  if [[ -n ${CONNECT_ARGUMENT:-} ]] && ! set_connect_image "${CONNECT_ARGUMENT#-connect-image=}" 2>/dev/null; then
    log "Could not give customers their Connect image again; run just dev-up"
  fi
  # The workers keep their copy until dev-up prunes earlier builds.
  [[ -z ${base_image:-} || $base_image == "${candidate:-}" ]] || docker rmi "$base_image" >/dev/null 2>&1 || true
  docker rmi changeport/connect:base >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "public.$table" | pg >/dev/null 2>&1 || true
  pg -c "DROP TABLE IF EXISTS $table" >/dev/null 2>&1 || true
  if [[ -n ${bootstrap:-} ]]; then
    for _ in $(seq 20); do
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  fi
  rm -rf "$work"
}
trap cleanup EXIT

CONNECT_ARGUMENT=$(connect_argument)
[[ -n $CONNECT_ARGUMENT ]] || die "the provisioner names no Connect image"
candidate=$(content_tag "$CONNECT_IMAGE" 2>/dev/null) || die "no $CONNECT_IMAGE: run just dev-up"
[[ ${CONNECT_ARGUMENT#-connect-image=} == "$candidate" ]] ||
  die "customers get ${CONNECT_ARGUMENT#-connect-image=}, not this Connect image, $candidate: run just dev-up"
log "Building the Connect image of $base ($(git rev-parse --short "$base"))"
git archive "$base" images/connect | tar -x -C "$work"
candidate_container=$(docker create "$candidate")
for ours in apicurio-converter/changeport-registry-client.jar debezium-connector-postgres/{changeport-numerics,changeport-nulls}.jar; do
  docker cp -q "$candidate_container:/opt/kafka/plugins/$ours" "$work/images/connect/"
  echo "COPY ${ours#*/} /opt/kafka/plugins/$ours" >>"$work/images/connect/Dockerfile"
done
docker rm "$candidate_container" >/dev/null
strimzi=$(sed -n 's/^ARG STRIMZI_KAFKA_IMAGE=//p' images/connect/Dockerfile)
[[ -n $strimzi ]] || die "images/connect/Dockerfile names no STRIMZI_KAFKA_IMAGE"
# shellcheck disable=SC2046 # the cache arguments are separate words
retry_network docker buildx build --load --quiet $(build_cache_args connect-base) --build-arg "STRIMZI_KAFKA_IMAGE=$strimzi" \
  -t changeport/connect:base "$work/images/connect" >/dev/null
base_image=$(content_tag changeport/connect:base)
docker tag changeport/connect:base "$base_image"
kind_load "$(kind get nodes --name "$CLUSTER_NAME" | grep -v control-plane | paste -sd , -)" "$base_image"
debezium() { docker image inspect -f '{{index .Config.Labels "io.changeport.debezium.version"}} with Apicurio {{index .Config.Labels "io.changeport.apicurio.version"}}' "$1"; }
log "Debezium $(debezium "$base_image") at $base, and $(debezium "$candidate") here"

log "Source $source_name streams on the base image"
set_connect_image "$base_image"
definitions=()
for column in "${columns[@]}"; do definitions+=("\"${column%%:*}\" ${column#*:}"); done
pg -c "CREATE TABLE $table ($(IFS=,; echo "${definitions[*]}"), PRIMARY KEY (bigint, uuid, text))"
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "public.$table" | pg
create_source_as_console "$namespace" "$source_name" "$id" "$password" "public.$table" 3600000
wait_source_streaming "$namespace" "$source_name"
wait_connect_image "$base_image"
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")
row 1
save_schemas "$schemas/before"

log "The Connect workers roll to this image, and the source streams on"
set_connect_image "$candidate"
CONNECT_ARGUMENT=""
wait_connect_image "$candidate"
row 2
save_schemas "$schemas/after"

log "The schemas each wrote a row with stay compatible both ways, and mean the same"
go run ./cmd/debeziumschemas -before "$schemas/before" -after "$schemas/after" ||
  die "consumers of one image cannot read what the other writes; see docs/runbook.md, \"Upgrading Debezium\""
log "Debezium upgrade test passed: Debezium $(debezium "$base_image") and $(debezium "$candidate") write schemas each other's consumers read"
