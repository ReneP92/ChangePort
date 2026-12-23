#!/usr/bin/env bash
# Tests a Snowflake destination of a custom source end to end on kind
# (docs/snowflake.md, Custom sources), against the Snowflake test account
# (README.md, Snowflake). The customer writes a topic of 3 partitions before
# it joins a custom source, then the source's program writes keyed Avro
# messages to it and to a second topic, through the registry gateway, as
# cmd/customwriter does: upserts of two versions of the value schema on
# the same keys, and deletes. A destination of the source lands only what
# came after each topic joined, a field the older version lacks holding its
# default, and every message exactly once from the 3 partitions, through a
# sink killed while a batch loads and again while one commits. A message
# whose key is not Avro, and one of the other topic's schema, each stop the
# table at it, the earlier messages landed; skipping each, as the console
# does, resumes the table, and a resync, which rebuilds from where the
# topic joined, stops at neither. The customer's own user cannot add
# partitions to a topic the destination lands, and removing the second topic
# from the source stops its table, its rows kept. What the customer writes
# to it meanwhile is not the source's: added back, the topic joins again and
# its table stops, asking for a resync, whose copy waits at a message that
# breaks the rules until it is skipped, and then holds only what was
# written since the topic joined again. Without the test account in the environment or
# .env, it skips.
# Usage: hack/snowflake-custom-sink-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=snowflake-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/snowflake-lib.sh"

customer=${1:-demo}
namespace=customer-$customer

if ! snowflake_test_account; then
  log "Snowflake custom sink test skipped: no $SNOWFLAKE_MISSING in the environment or .env (README.md, Snowflake)"
  exit 0
fi

started=$(date +%s)
run=$RANDOM
source_name="land-$run"
# A dash and a dot, which land as underscores.
orders="land-orders-$run"
payments="land.payments.$run"
console="system:serviceaccount:changeport:changeport-console"
# The account tests' sweep drops the users, roles and network policies of
# destinations named run, and the RUN_ schemas, that a crashed run leaves
# (internal/snowflake/account_test.go).
destination=run
destination_id=$(random_string a-z0-9 6)
upper_id=$(tr '[:lower:]' '[:upper:]' <<<"$destination_id")
schema="RUN_KIND_$upper_id"
# The destination's user, whose queries the test role sees, as the setup
# SQL grants it the destination's role.
user="CHANGEPORT_RUN_$upper_id"
# What the source's program wrote to orders, a command a line, from which
# the warehouse table's rows follow: each ID's last.
written=""
work=$(mktemp -d)

ensure_kubectl
# Runs SQL from stdin on the test account as its test user.
snowflake() { go run ./cmd/snowflakesql -step run; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
table_state() { destination_field "$namespace" "$destination" ".status.tables[?(@.name==\"$1\")].$2"; }
warehouse_table() { echo "CHANGEPORT_TEST.\"$schema\".\"$(table_state "$1" warehouseTable)\""; }
source_field() { kubectl -n "$namespace" get customsource "$source_name" -o jsonpath="{$1}" 2>/dev/null; }
# Writes commands from stdin to a topic as the source's program, and
# prints what cmd/customwriter printed for each; the commands to orders
# are kept in written.
# Usage: write <topic> [customwriter arguments] <<<commands
write() {
  local topic=$1 commands
  commands=$(cat)
  docker run -i "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint /config/customwriter "$KAFKA_IMAGE" \
    -bootstrap "$bootstrap" -ca /config/ca.crt -user "source-$source_name" -password "$source_password" \
    -registry "https://$REGISTRY_HOST" -topic "$topic" "${@:2}" <<<"$commands" ||
    die "the source's program could not write $topic: $(head -3 <<<"$commands")"
  [[ $topic != "$orders" ]] || printf '%s\n' "$commands" >>"$written"
}
# Writes commands from stdin to a topic as write does, once the source's
# rights on it let it: a topic added back joins before they reach the
# registry gateway and the brokers. A refused attempt writes nothing, as the
# topic's end shows, and is made again.
# Usage: write_once_allowed <topic> [customwriter arguments] <<<commands
write_once_allowed() {
  local topic=$1 commands end out
  commands=$(cat)
  end=$(topic_end "$topic")
  for _ in $(seq 30); do
    if out=$(docker run -i "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint /config/customwriter "$KAFKA_IMAGE" \
      -bootstrap "$bootstrap" -ca /config/ca.crt -user "source-$source_name" -password "$source_password" \
      -registry "https://$REGISTRY_HOST" -topic "$topic" "${@:2}" <<<"$commands" 2>"$work/write.err"); then
      printf '%s\n' "$out"
      return
    fi
    grep -qE "403 Forbidden|TOPIC_AUTHORIZATION_FAILED" "$work/write.err" ||
      die "the source's program could not write $topic: $(cat "$work/write.err")"
    [[ $(topic_end "$topic") == "$end" ]] || die "a refused write to $topic wrote some of its messages: $(cat "$work/write.err")"
    sleep 5
  done
  die "the source's program may not write $topic after 2.5 minutes: $(cat "$work/write.err")"
}
topic_end() { kafka kafka-get-offsets.sh --command-config /config/client.properties --topic "$1" | awk -F: '{ end += $3 } END { print end + 0 }'; }
# The rows orders' warehouse table should hold, each ID's last upsert as
# ID:AMOUNT:NOTE by ID, a value of the first version with the second's
# default note.
want_rows() {
  awk '$1 == "upsert" { row[$2] = $2 ":" $3 ":" ($4 == "" ? "none yet" : $4) }
    $1 == "delete" { delete row[$2] }
    $1 == "bulk" { for (id = $2; id <= $3; id++) row[id] = id ":" $4 ":none yet" }
    END { for (id in row) print row[id] }' "$written" | sort -t: -k1,1n
}
rows_sf() { echo "SELECT ID || ':' || AMOUNT || ':' || COALESCE(NOTE, 'NULL') FROM $(warehouse_table "$orders") WHERE NOT _CHANGEPORT_DELETED ORDER BY ID;" | snowflake; }
# The row count and the sum of the amounts, to wait on without reading
# every row each time.
digest_want() { want_rows | awk -F: '{ n++; sum += $2 } END { printf "%d %d\n", n, sum }'; }
digest_sf() { echo "SELECT COUNT(*) || ' ' || COALESCE(SUM(AMOUNT), 0) FROM $(warehouse_table "$orders") WHERE NOT _CHANGEPORT_DELETED;" | snowflake; }
# Waits up to 5 minutes until orders' warehouse table holds what the source's
# program wrote, then compares it row by row.
wait_landed() {
  local want got=""
  want=$(digest_want)
  for _ in $(seq 50); do
    got=$(digest_sf 2>&1 || true)
    [[ $got == "$want" ]] && break
    sleep 6
  done
  want_rows >"$work/want.rows"
  rows_sf >"$work/landed.rows"
  cmp -s "$work/want.rows" "$work/landed.rows" ||
    die "the warehouse table of $orders ($got) is not what was written ($want) 5 minutes on, the table $(table_state "$orders" state): $(table_state "$orders" message)"$'\n'"$(diff "$work/want.rows" "$work/landed.rows" | head -20)"
  twice=$(echo "SELECT COUNT(*) - COUNT(DISTINCT ID) FROM $(warehouse_table "$orders");" | snowflake)
  [[ $twice == 0 ]] || die "the warehouse table of $orders holds $twice rows twice"
}
wait_state() {
  for _ in $(seq 60); do
    [[ $(table_state "$1" state) == "$2" ]] && return
    sleep 5
  done
  die "the table of $1 is $(table_state "$1" state), not $2, after 5 minutes: $(table_state "$1" message)"
}
# Checks that orders' table stopped at a message, as the source's program
# wrote it at "partition offset", saying what is wrong with it.
# Usage: stopped_at <partition offset> <message part>
stopped_at() {
  local partition=${1% *} offset=${1#* } message
  wait_state "$orders" Stopped
  [[ $(table_state "$orders" stoppedAt.partition) == "$partition" && $(table_state "$orders" stoppedAt.offset) == "$offset" &&
    $(table_state "$orders" stoppedAt.topic) == "$orders" ]] ||
    die "the table of $orders stopped at $(table_state "$orders" stoppedAt), want partition $partition, offset $offset"
  message=$(table_state "$orders" message)
  [[ $message == *"partition $partition, offset $offset"*"$2"* ]] || die "the table of $orders stopped saying \"$message\", want \"$2\""
}
# Skips the message a topic's table stopped at, or its resync's copy waits
# at, as the console's API does, as its service account
# (web/e2e/clerk/destinations.spec.ts runs that API): it adds the place to
# spec.skips.
# Usage: skip_stopped [topic] [stoppedAt|resync.stoppedAt]
skip_stopped() {
  local topic=${1:-$orders} place=${2:-stoppedAt} skips
  skips=$(kubectl -n "$namespace" get snowflakedestination "$destination" -o json |
    jq -c '{spec: {skips: ((.spec.skips // []) + [.status.tables[] | select(.name == "'"$topic"'") | .'"$place"'])}}')
  kubectl -n "$namespace" patch --as "$console" snowflakedestination "$destination" --type merge -p "$skips" >/dev/null
}
# Requests a resync of a topic's table, as the console's API does.
resync() {
  kubectl -n "$namespace" annotate --as "$console" --overwrite snowflakedestination "$destination" \
    "changeport.io/resync-requested={\"$1\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" >/dev/null
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  if (($? != 0)); then
    local out="$ROOT/diagnostics/$destination-$destination_id"
    mkdir -p "$out"
    kubectl -n "$namespace" get snowflakedestination "$destination" -o yaml >"$out/destination.yaml" 2>&1 || true
    kubectl -n "$namespace" get customsource "$source_name" -o yaml >"$out/source.yaml" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --tail=-1 >"$out/sink.log" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --previous --tail=-1 >"$out/sink-previous.log" 2>&1 || true
    cp "$work"/*.rows "$written" "$out/" 2>/dev/null || true
    log "Kept destination $destination, source $source_name, the sink's logs and the rows in diagnostics/$destination-$destination_id"
  fi
  kubectl -n "$namespace" delete snowflakedestination "$destination" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  { go run ./cmd/snowflakesql -step cleanup -destination "$destination" -id "$destination_id" -schema "$schema" &&
    echo "DROP SCHEMA IF EXISTS CHANGEPORT_TEST.\"$schema\";"; } | snowflake >/dev/null 2>&1 || true
  # The subjects go while the source keeps the registry up.
  local subject topic
  for subject in "$orders-key" "$orders-value" "$payments-key" "$payments-value"; do
    for query in "" "?permanent=true"; do
      kubectl -n "$namespace" exec deploy/changeport-registry -- curl -sf -m 10 -X DELETE \
        "http://localhost:8080/apis/ccompat/v7/subjects/$subject$query" >/dev/null 2>&1 || true
    done
  done
  kubectl -n "$namespace" delete customsource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  for topic in "$orders" "$payments"; do
    for _ in $(seq 20); do
      [[ -n ${bootstrap:-} ]] || break
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$topic" >/dev/null 2>&1 && break
      sleep 3
    done
  done
  rm -rf "$work"
}
trap cleanup EXIT
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")
written="$work/orders.commands"
: >"$written"
GOOS=linux GOARCH=$(docker version -f '{{.Server.Arch}}') CGO_ENABLED=0 go build -o "$work/customwriter" ./cmd/customwriter

log "Snowflake custom sink test for customer $customer: source $source_name with topics $orders and $payments"
kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$orders" --partitions 3 >/dev/null
kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$payments" --partitions 1 >/dev/null
# What the customer wrote before the topic joined the source is not the
# source's, and breaks its rules: a table that read it would stop at it.
seq 1 30 | sed 's/.*/before-&:not avro/' | docker run -i "${KAFKA_CLIENT[@]}" --entrypoint /opt/kafka/bin/kafka-console-producer.sh "$KAFKA_IMAGE" \
  --bootstrap-server "$bootstrap" --producer.config /config/client.properties --topic "$orders" \
  --property parse.key=true --property key.separator=: --request-required-acks all >/dev/null
before=$(kafka kafka-get-offsets.sh --command-config /config/client.properties --topic "$orders" | awk -F: '$3 > 0 { n++ } END { print n + 0 }')
[[ $before == 3 ]] || die "the customer's messages before the source reached $before of $orders's 3 partitions"

kubectl apply -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: CustomSource
metadata: {name: $source_name, namespace: $namespace}
spec: {id: $(random_string a-z0-9 6), topics: ["$orders", "$payments"]}
SOURCE
for _ in $(seq 90); do
  [[ $(source_field '.status.conditions[?(@.type=="Ready")].status') == True ]] && break
  sleep 2
done
[[ $(source_field '.status.topics[*].name') == "$orders $payments" ]] ||
  die "source $source_name's joined topics are \"$(source_field '.status.topics[*].name')\": $(source_field '.status.conditions[?(@.type=="Ready")].message')"
joined=$(source_field ".status.topics[?(@.name==\"$orders\")].joinedAt[*].offset")
[[ $(tr ' ' '+' <<<"$joined" | bc) == 30 ]] || die "topic $orders joined at offsets $joined, want the customer's 30 messages behind"
kubectl -n "$namespace" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
prepare_registry_client "$customer" "$work"
source_password=$(kubectl -n "$namespace" get secret "source-$source_name" -o jsonpath='{.data.password}' | base64 -d)
[[ -n $source_password ]] || die "source $source_name's user has no password"
wait_registry_sign_in "source-$source_name" "$source_password"

# Older and newer producers on the same keys: the older version comes
# first, the newer one, which adds a note, then registers as the topic's
# latest, and the older producer goes on writing.
log "The source's program writes upserts of two versions and deletes"
{
  for id in $(seq 1 300); do echo "upsert $id $((id * 10))"; done
  for id in $(seq 3 3 300); do echo "upsert $id $((id * 10 + 1)) newer"; done
  for id in $(seq 7 7 300); do echo "delete $id"; done
  for id in $(seq 14 14 300); do echo "upsert $id $((id * 10 + 2))"; done
  echo "delete 9999"
} | write "$orders" >/dev/null
for id in $(seq 1 20); do echo "upsert $id $((id * 100))"; done | write "$payments" -value payment >/dev/null

log "Creating destination $destination of $source_name in schema $schema"
start_snowflake_destination "$namespace" "$destination" "$destination_id" "custom:$source_name" "$schema" 60 "$orders,$payments"
wait_state "$orders" Merging
wait_state "$payments" Merging
[[ $(table_state "$orders" warehouseTable) == "LAND_ORDERS_$run" && $(table_state "$payments" warehouseTable) == "LAND_PAYMENTS_$run" ]] ||
  die "the topics land in $(table_state "$orders" warehouseTable) and $(table_state "$payments" warehouseTable)"
wait_landed
log "$orders: $(wc -l <"$work/want.rows" | tr -d ' ') rows, each once, none of what came before it joined"

# The destination's merges, many rows each, while the sink is killed.
bulk_change() { echo "bulk 100001 160000 $1" | write "$orders" >/dev/null; }
log "The sink is killed while a batch loads, and comes back"
kill_sink_during COPY "loading a batch, outside its transaction"
log "The sink is killed while a batch commits, inside its transaction, and comes back"
kill_sink_during MULTI_STATEMENT "committing a batch, inside its transaction"
wait_landed
landed=$(echo "SELECT COUNT(DISTINCT _CHANGEPORT_PARTITION) FROM $(warehouse_table "$orders");" | snowflake)
[[ $landed == 3 ]] || die "the warehouse table of $orders holds rows of $landed of its topic's 3 partitions"
log "$orders: $(wc -l <"$work/want.rows" | tr -d ' ') rows, each once, from its 3 partitions"

log "A message whose key is not Avro stops the table at it, until skipped"
place=$(echo "raw 1" | write "$orders")
for id in $(seq 301 310); do echo "upsert $id $id"; done | write "$orders" >/dev/null
stopped_at "$place" "has a key that is not Avro"
skip_stopped
wait_state "$orders" Merging
wait_landed

log "A message of the other topic's schema stops the table at it, until skipped"
place=$(echo "foreign $payments 777777" | write "$orders")
for id in $(seq 311 320); do echo "upsert $id $id newer"; done | write "$orders" >/dev/null
stopped_at "$place" "which is no version of $orders-value"
skip_stopped
wait_state "$orders" Merging
wait_landed
[[ $(kubectl -n "$namespace" get snowflakedestination "$destination" -o jsonpath='{.spec.skips[*].offset}' | wc -w | tr -d ' ') == 2 ]] ||
  die "the destination keeps the skips $(kubectl -n "$namespace" get snowflakedestination "$destination" -o jsonpath='{.spec.skips}')"

log "A resync rebuilds the table from where the topic joined, past the skipped messages"
resync "$orders"
for _ in $(seq 150); do
  case $(table_state "$orders" resync.state) in
  Done) [[ $(table_state "$orders" state) == Merging ]] && break ;;
  Failed) die "the resync of $orders failed: $(table_state "$orders" resync.message)" ;;
  esac
  [[ $(table_state "$orders" state) != Stopped ]] || die "the resync of $orders stopped: $(table_state "$orders" message)"
  sleep 4
done
[[ $(table_state "$orders" resync.state) == Done ]] ||
  die "the resync of $orders is $(table_state "$orders" resync.state) after 10 minutes: $(table_state "$orders" resync.message)"
wait_landed

log "The customer's own user cannot add partitions to the landed topic"
refused=$(kafka kafka-topics.sh --command-config /config/client.properties --alter --topic "$orders" --partitions 6 2>&1 || true)
grep -qE "TopicAuthorization|not authorized|Authorization failed" <<<"$refused" || die "the customer's user added partitions to $orders: $refused"
[[ $(kafka kafka-topics.sh --command-config /config/client.properties --describe --topic "$orders" | grep -c "Partition: ") == 3 ]] ||
  die "topic $orders no longer has 3 partitions"

log "Removing $payments from the source stops its table, its rows kept"
rows=$(echo "SELECT COUNT(*) FROM $(warehouse_table "$payments");" | snowflake)
[[ $rows == 20 ]] || die "the warehouse table of $payments holds $rows rows, want 20"
kubectl -n "$namespace" patch customsource "$source_name" --type merge -p "{\"spec\":{\"topics\":[\"$orders\"]}}" >/dev/null
wait_state "$payments" Refused
[[ $(table_state "$payments" message) == *"$payments"* ]] || die "the table of $payments is refused saying \"$(table_state "$payments" message)\""
[[ $(echo "SELECT COUNT(*) FROM $(warehouse_table "$payments");" | snowflake) == "$rows" ]] || die "the refused table of $payments lost rows"
[[ $(table_state "$orders" state) == Merging ]] || die "the table of $orders is $(table_state "$orders" state) once $payments left the source"

log "Out of the source, $payments is the customer's own user's to write"
admin_user=$(sed -n 's/.*username="\([^"]*\)".*/\1/p' "$work/client.properties")
admin_password=$(sed -n 's/.*password="\([^"]*\)".*/\1/p' "$work/client.properties")
for attempt in $(seq 40); do
  echo "raw 5" | docker run -i "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint /config/customwriter "$KAFKA_IMAGE" \
    -bootstrap "$bootstrap" -ca /config/ca.crt -user "$admin_user" -password "$admin_password" \
    -registry "https://$REGISTRY_HOST" -topic "$payments" >/dev/null 2>&1 && break
  ((attempt < 40)) || die "the customer's own user still may not write $payments, out of the source, after 4 minutes"
  sleep 6
done

log "Added back, $payments joins again, and its table stops, asking for a resync"
kubectl -n "$namespace" patch customsource "$source_name" --type merge -p "{\"spec\":{\"topics\":[\"$orders\",\"$payments\"]}}" >/dev/null
for _ in $(seq 60); do
  [[ $(table_state "$payments" state) == Stopped ]] && break
  sleep 5
done
rejoined=$(source_field ".status.topics[?(@.name==\"$payments\")].joinedAt[0].offset")
((rejoined > 20)) || die "topic $payments joined again at offset $rejoined, want past its 20 upserts and what its customer wrote meanwhile"
[[ $(table_state "$payments" state) == Stopped && -z $(table_state "$payments" stoppedAt) &&
  $(table_state "$payments" message) == "The topic $payments holds messages from offset 20 to $rejoined, written while the topic was out of its source, which are not the source's: resync the table." ]] ||
  die "the table of $payments, joined again, is $(table_state "$payments" state) at \"$(table_state "$payments" stoppedAt)\": $(table_state "$payments" message)"
place=$( {
  for id in $(seq 21 25); do echo "upsert $id $((id * 100))"; done
  echo "raw 26"
  for id in $(seq 26 30); do echo "upsert $id $((id * 100))"; done
} | write_once_allowed "$payments" -value payment | sed -n 6p)
resync "$payments"
for _ in $(seq 60); do
  [[ -n $(table_state "$payments" resync.stoppedAt.offset) ]] && break
  sleep 5
done
[[ $(table_state "$payments" resync.state) == Copying && "$(table_state "$payments" resync.stoppedAt.partition) $(table_state "$payments" resync.stoppedAt.offset)" == "$place" ]] ||
  die "the resync of $payments is $(table_state "$payments" resync.state) at $(table_state "$payments" resync.stoppedAt), want its copy waiting at $place: $(table_state "$payments" resync.message)"
[[ $(table_state "$payments" resync.message) == *"has a key that is not Avro"* ]] ||
  die "the resync of $payments waits saying \"$(table_state "$payments" resync.message)\""
[[ $(echo "SELECT COUNT(*) FROM $(warehouse_table "$payments");" | snowflake) == 20 ]] || die "the table of $payments lost rows while its copy waits"

log "Skipped, the copy goes on, and the table holds what was written since $payments joined again"
skip_stopped "$payments" resync.stoppedAt
for _ in $(seq 60); do
  [[ $(table_state "$payments" resync.state) == Done ]] && break
  [[ $(table_state "$payments" resync.state) != Failed ]] || die "the resync of $payments failed: $(table_state "$payments" resync.message)"
  sleep 5
done
[[ $(table_state "$payments" resync.state) == Done ]] || die "the resync of $payments is $(table_state "$payments" resync.state): $(table_state "$payments" resync.message)"
wait_state "$payments" Merging
ids=$(echo "SELECT MIN(ID) || '-' || MAX(ID) || ':' || COUNT(*) FROM $(warehouse_table "$payments") WHERE NOT _CHANGEPORT_DELETED;" | snowflake)
[[ $ids == "21-30:10" ]] || die "the table of $payments holds IDs $ids, want 21-30:10, only what was written since it joined again"

log "Snowflake custom sink test passed in $((($(date +%s) - started) / 60)) minutes"
