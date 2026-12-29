#!/usr/bin/env bash
# Proves what a streaming destination promises (CHA-141, docs/snowflake.md,
# Testing), on kind against the Snowflake test account (README.md,
# Snowflake), with tables of the run's own in the stand-in database
# (deploy/base/source-postgres), printing what it measured:
# - under a steady load, a change a second in each of 5 tables for 5
#   minutes, every change can be read in Snowflake within 60 seconds of its
#   commit in Postgres;
# - with nothing new, the destination sends Snowflake nothing;
# - a table whose column changed in a way its warehouse table cannot follow
#   stops alone, and once that is put right and an admin checks the
#   destination, catches up at once, not at its next try 5 minutes later.
# With BACKLOG=1, the destination first catches up with 2 million rows of 4
# more tables, while the sink's memory stays below its limit. With ALERTS=1,
# the alert SnowflakeStreamBehind fires within 3 minutes of a change that
# does not land, as the sink is gone, as the source cannot read its database
# and as Kafka Connect is gone, and not for a sink that restarts or a source
# paused.
# Without the test account in the environment or .env, it skips.
# Usage: [BACKLOG=1] [ALERTS=1] [MINUTES=n] hack/snowflake-streaming-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=snowflake-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/snowflake-lib.sh"

customer=${1:-demo}
namespace=customer-$customer
steps=$((${MINUTES:-5} * 60))

if ! snowflake_test_account; then
  log "Snowflake streaming test skipped: no $SNOWFLAKE_MISSING in the environment or .env (README.md, Snowflake)"
  exit 0
fi

started=$(date +%s)
source_name="stream-$RANDOM"
source_id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
role="changeport_${source_name//-/_}_$source_id"
steady=()
for n in 1 2 3 4 5; do steady+=("stream_${source_id}_$n"); done
backlog=()
if [[ -n ${BACKLOG:-} ]]; then
  for n in 1 2 3 4; do backlog+=("backlog_${source_id}_$n"); done
fi
backlog_rows=500000
all=("${steady[@]}" "${backlog[@]}")
tables=$(printf 'public.%s,' "${all[@]}")
tables=${tables%,}
writer_procedure="stream_write_$source_id"
# Named run, for the account tests' sweep, as in snowflake-exactly-once-test.sh.
destination=run
destination_id=$(random_string a-z0-9 6)
upper_id=$(tr '[:lower:]' '[:upper:]' <<<"$destination_id")
schema="RUN_KIND_$upper_id"
user="CHANGEPORT_RUN_$upper_id"
work=$(mktemp -d)
watcher="" sampler="" holder=""

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$source_id" "$@"; }
snowflake() { "$work/snowflakesql" -step run; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
table_state() { destination_field "$namespace" "$destination" ".status.tables[?(@.name==\"$1\")].$2"; }
warehouse_table() { echo "CHANGEPORT_TEST.\"$schema\".\"$(tr '[:lower:]' '[:upper:]' <<<"$1")\""; }
stop_background() {
  local pid
  for pid in "$watcher" "$sampler" "$holder" "${METRICS_FORWARD:-}"; do
    [[ -z $pid ]] || kill "$pid" 2>/dev/null || true
  done
  watcher="" sampler="" holder=""
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  if (($? != 0)); then
    local out="$ROOT/diagnostics/$destination-$destination_id"
    mkdir -p "$out"
    kubectl -n "$namespace" get snowflakedestination "$destination" -o yaml >"$out/destination.yaml" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --tail=-1 >"$out/sink.log" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --previous --tail=-1 >"$out/sink-previous.log" 2>&1 || true
    log "Kept destination $destination and the sink's logs in diagnostics/$destination-$destination_id"
    keep_source_diagnostics "$namespace" "$source_name"
  fi
  stop_background
  kubectl -n "$namespace" scale deployment/changeport-sink --replicas=1 >/dev/null 2>&1 || true
  pg -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'CALL $writer_procedure%'" -c "ALTER ROLE \"$role\" REPLICATION" >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete snowflakedestination "$destination" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  { "$work/snowflakesql" -step cleanup -destination "$destination" -id "$destination_id" -schema "$schema" &&
    echo "DROP SCHEMA IF EXISTS CHANGEPORT_TEST.\"$schema\";"; } | snowflake >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "$tables" | pg >/dev/null 2>&1 || true
  pg -c "DROP PROCEDURE IF EXISTS $writer_procedure; DROP TABLE IF EXISTS $(tr ' ' ',' <<<"${all[*]}")" >/dev/null 2>&1 || true
  local table
  for table in "${all[@]}"; do
    for _ in $(seq 20); do
      [[ -n ${bootstrap:-} ]] || break
      kafka kafka-topics.sh --command-config /config/client.properties --delete --if-exists --topic "$source_name.public.$table" >/dev/null 2>&1 && break
      sleep 3
    done
  done
  rm -rf "$work"
}
trap cleanup EXIT
go build -o "$work/snowflakesql" ./cmd/snowflakesql
prepare_kafka_client "$customer" "$work"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$work/client.properties")

# Runs a query on each of the tables, T standing for the table's name and
# W for its warehouse table, joined into one.
each() {
  local query=$1 table one joined=""
  shift
  for table in "$@"; do
    one=${query//\{T\}/$table}
    joined+="${joined:+ UNION ALL }${one//\{W\}/$(warehouse_table "$table")}"
  done
  echo "$joined"
}
# Waits up to minutes until each table's rows are the same in Postgres and
# in Snowflake, by their number and a digest of them.
wait_equal() {
  local minutes=$1 want got=""
  shift
  want=$(pg -F ' ' -c "$(each "SELECT '{T}', count(*), coalesce(sum(('x' || substr(md5(id || ':' || coalesce(note, 'NULL')), 1, 8))::bit(32)::bigint), 0) FROM {T}" "$@") ORDER BY 1")
  for _ in $(seq $((minutes * 6))); do
    got=$(echo "$(each "SELECT '{T}', COUNT(*), COALESCE(SUM(TO_NUMBER(SUBSTR(MD5(ID || ':' || COALESCE(NOTE, 'NULL')), 1, 8), 'XXXXXXXX')), 0) FROM {W} WHERE NOT _CHANGEPORT_DELETED" "$@") ORDER BY 1;" | snowflake 2>&1 | tr '\t' ' ') || true
    [[ $got == "$want" ]] && return
    sleep 10
  done
  die "after $minutes minutes the tables in Snowflake hold"$'\n'"$got"$'\n'"and in Postgres"$'\n'"$want"
}

log "Snowflake streaming test for customer $customer: ${#all[@]} tables of source $source_name"
for table in "${steady[@]}"; do
  pg -c "CREATE TABLE $table (id bigint PRIMARY KEY, amount numeric(14,2) NOT NULL, note text, made_at timestamptz(6) NOT NULL);
    INSERT INTO $table VALUES (0, 0, 'first', now())" >/dev/null
done
for table in "${backlog[@]}"; do
  pg -c "CREATE TABLE $table (id bigint PRIMARY KEY, note text);
    INSERT INTO $table SELECT g, repeat(md5(g::text), 20) FROM generate_series(1, $backlog_rows) g" >/dev/null
done
# Each step, a second, adds a row to each table and changes an older one,
# in a transaction per table; made_at is when it commits, within a
# millisecond or so.
pg >/dev/null <<SQL
CREATE PROCEDURE $writer_procedure(steps integer) LANGUAGE plpgsql AS \$\$
DECLARE
  began timestamptz := clock_timestamp();
  t text;
BEGIN
  FOR i IN 1..steps LOOP
    FOREACH t IN ARRAY string_to_array('$(tr ' ' ',' <<<"${steady[*]}")', ',') LOOP
      EXECUTE format('UPDATE %I SET note = %L WHERE id = %s', t, 'changed by ' || i, i / 2);
      EXECUTE format('INSERT INTO %I VALUES (%s, %s, %L, clock_timestamp())', t, i, i / 4.0, 'step ' || i);
      COMMIT;
    END LOOP;
    PERFORM pg_sleep(greatest(0, extract(epoch FROM began + i * interval '1 second' - clock_timestamp())));
  END LOOP;
END
\$\$;
SQL
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "$tables" | pg
create_source_as_console "$namespace" "$source_name" "$source_id" "$password" "$tables" 3600000
wait_source_streaming "$namespace" "$source_name"

log "Creating the streaming destination $destination in schema $schema"
start_snowflake_destination "$namespace" "$destination" "$destination_id" "$source_name" "$schema" streaming "$tables"
if ((${#backlog[@]} > 0)); then
  log "It catches up with $((backlog_rows * ${#backlog[@]})) rows of ${#backlog[@]} tables"
  find_sink
  # What the kernel would count towards the container's limit without what
  # it can drop: the working set, as Kubernetes reckons it.
  # shellcheck disable=SC2016 # expanded on the node
  docker exec "$sink_node" sh -c 'cg=/sys/fs/cgroup$(cut -d: -f3 "/proc/$1/cgroup" | sed "s#^/\.\./\.\.##"); while sleep 0.5; do
    echo $(($(cat "$cg/memory.current") - $(sed -n "s/^inactive_file //p" "$cg/memory.stat"))); done' sh "$sink_pid" >"$work/memory" 2>"$work/memory.err" &
  sampler=$!
  began=$SECONDS
fi
wait_equal 15 "${all[@]}"
if ((${#backlog[@]} > 0)); then
  took=$((SECONDS - began))
  kill "$sampler" 2>/dev/null || true
  sampler=""
  peak=$(sort -n "$work/memory" | tail -1)
  [[ $peak =~ ^[0-9]+$ ]] || die "the sink's memory was not measured: $(cat "$work/memory.err")"
  [[ $(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.status.containerStatuses[0].restartCount}') == "$sink_restarts" ]] ||
    die "the sink restarted while it caught up, its memory at $((peak >> 20)) MiB"
  log "It caught up in $took seconds, the sink holding $((peak >> 20)) MiB at most"
  ((peak >> 20 < 850)) || die "the sink held $((peak >> 20)) MiB, too close to its container's 1 GiB: lower sink.DefaultStreamingBytes"
fi

log "Under a steady load, a change a second in each of ${#steady[@]} tables for $((steps / 60)) minutes, every change lands within a minute"
# How far Postgres's clock is ahead of this machine's, which keeps to
# Snowflake's (now).
before=$(now)
postgres_now=$(pg -c "SELECT extract(epoch FROM clock_timestamp())")
ahead=$(awk -v a="$before" -v b="$(now)" -v p="$postgres_now" 'BEGIN { printf "%.3f", p - (a + b) / 2 }')
seen="CHANGEPORT_TEST.\"$schema\".SEEN"
echo "CREATE TRANSIENT TABLE $seen (T TEXT, ID NUMBER, SEEN_AT TIMESTAMP_TZ);" | snowflake >/dev/null
# Looks every 2 seconds, on the warehouse, until a minute after the writer,
# in one statement on one line, as the runner ends one at a line's semicolon.
look="INSERT INTO $seen SELECT T, ID, CURRENT_TIMESTAMP() FROM ($(each "SELECT '{T}' AS T, MAX(ID) AS ID FROM {W}" "${steady[@]}"))"
echo "EXECUTE IMMEDIATE \$\$ BEGIN LET UNTIL_AT TIMESTAMP_TZ := DATEADD('second', $((steps + 75)), CURRENT_TIMESTAMP()); WHILE (CURRENT_TIMESTAMP() < UNTIL_AT) DO $look; CALL SYSTEM\$WAIT(1500, 'MILLISECONDS'); END WHILE; RETURN 'done'; END; \$\$;" |
  snowflake >"$work/watcher.log" 2>&1 &
watcher=$!
pg -c "CALL $writer_procedure($steps)" >/dev/null
wait "$watcher" || die "watching the tables failed: $(cat "$work/watcher.log")"
watcher=""
IFS=$'\t' read -r changes median slowest < <(echo "WITH LANDED AS ($(each "SELECT '{T}' AS T, ID, MADE_AT FROM {W} WHERE ID > 0" "${steady[@]}")),
  FIRST_SEEN AS (SELECT L.T, L.ID, DATEDIFF('millisecond', ANY_VALUE(L.MADE_AT), MIN(S.SEEN_AT)) / 1000 + ($ahead) AS SECONDS
    FROM LANDED L JOIN $seen S ON S.T = L.T AND S.ID >= L.ID GROUP BY L.T, L.ID)
  SELECT COUNT(*), ROUND(MEDIAN(SECONDS), 1), ROUND(MAX(SECONDS), 1) FROM FIRST_SEEN;" | snowflake)
[[ $changes == $((steps * ${#steady[@]})) ]] || die "$changes changes were seen in Snowflake, want $((steps * ${#steady[@]}))"
log "All $changes changes landed, half of them within $median seconds of their commit in Postgres and the slowest after $slowest"
awk -v s="$slowest" 'BEGIN { exit !(s < 60) }' || die "a change took $slowest seconds to land, more than a minute"
wait_equal 1 "${steady[@]}"

log "With nothing new, the destination sends Snowflake nothing for 2 minutes"
sleep 20
quiet_from=$(echo "SELECT DATE_PART(EPOCH_SECOND, CURRENT_TIMESTAMP())::NUMBER;" | snowflake)
sleep 120
asked=$(echo "SELECT TO_CHAR(START_TIME, 'HH24:MI:SS'), LEFT(QUERY_TEXT, 100) FROM TABLE(CHANGEPORT_TEST.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => '$user', END_TIME_RANGE_START => TO_TIMESTAMP_LTZ('$quiet_from'), RESULT_LIMIT => 1000)) WHERE START_TIME >= TO_TIMESTAMP_LTZ('$quiet_from') ORDER BY 1;" | snowflake)
[[ -z $asked ]] || die "with nothing new, the destination asked Snowflake:"$'\n'"$asked"

# Waits up to seconds until a table is in a state.
wait_state() {
  local table=$1 state=$2 seconds=$3 start=$SECONDS
  until [[ $(table_state "$table" state) == "$state" ]]; do
    ((SECONDS - start < seconds)) || die "$table is $(table_state "$table" state), not $state, after $seconds seconds: $(table_state "$table" message)"
    sleep 1
  done
  log "$table is $state after $((SECONDS - start)) seconds"
}
log "A change its warehouse table cannot follow stops one table, and the others go on"
broken=${steady[0]}
pg -c "ALTER TABLE $broken ALTER COLUMN amount TYPE numeric(18,4)" -c "UPDATE $broken SET amount = 1.2345 WHERE id = 1" >/dev/null
wait_state "$broken" Stopped 90
[[ $(table_state "$broken" message) == *"AMOUNT is NUMBER(14,2) in the warehouse table and now NUMBER(18,4)"* ]] ||
  die "the stopped table says: $(table_state "$broken" message)"
for table in "${steady[@]:1}"; do
  pg -c "UPDATE $table SET note = 'while another table is stopped' WHERE id = 1" >/dev/null
done
wait_equal 1 "${steady[@]:1}"
log "Put right, it catches up once an admin checks the destination"
echo "ALTER TABLE $(warehouse_table "$broken") DROP COLUMN AMOUNT;" | snowflake >/dev/null
kubectl -n "$namespace" annotate snowflakedestination "$destination" --overwrite "changeport.io/check-requested=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
wait_state "$broken" Merging 90
wait_equal 1 "$broken"

if [[ -n ${ALERTS:-} ]]; then
  # The answer to a query about the alert as vmalert records it once it
  # fires, past its for, over the last seconds, or nothing. VictoriaMetrics
  # leaves the latest 30 seconds out of its answers.
  firing() {
    curl -sf "http://127.0.0.1:$METRICS_PORT/api/v1/query" --data-urlencode \
      "query=min($1(ALERTS{alertname=\"SnowflakeStreamBehind\", alertstate=\"firing\", tenant=\"$customer\", destination=\"$destination\"}[$2s]))" |
      jq -r '.data.result[0].value[1] // ""' || die "VictoriaMetrics does not answer"
  }
  # Usage: expect_fires <when the change that does not land was made>
  expect_fires() {
    local first=""
    until [[ -n $first ]]; do
      (($(date +%s) - $1 < 240)) || die "SnowflakeStreamBehind does not fire within 3 minutes of a change that does not land"
      sleep 5
      first=$(firing tfirst_over_time $(($(date +%s) - $1)))
    done
    first=$((${first%.*} - $1))
    log "SnowflakeStreamBehind fires $first seconds after the change"
    ((first < 180)) || die "SnowflakeStreamBehind took more than 3 minutes to fire"
  }
  expect_quiet_again() {
    local start=$SECONDS
    while [[ -n $(firing max_over_time 45) ]]; do
      ((SECONDS - start < 300)) || die "SnowflakeStreamBehind still fires 5 minutes later"
      sleep 5
    done
    log "It is quiet again after $((SECONDS - start)) seconds"
  }
  # Usage: expect_none_for <seconds> <what happened>
  expect_none_for() {
    sleep $(($1 + 30))
    [[ -z $(firing max_over_time $(($1 + 30))) ]] || die "SnowflakeStreamBehind fired $2"
  }
  change() { pg -c "UPDATE ${steady[1]} SET note = '$1' WHERE id = 1" >/dev/null; }
  metrics_port_forward
  [[ -z $(firing max_over_time 90) ]] || die "SnowflakeStreamBehind fires for a destination that lands"

  log "The sink restarts, and nothing alerts"
  kubectl -n "$namespace" rollout restart deployment/changeport-sink >/dev/null
  change "while the sink restarts"
  expect_none_for 240 "as the sink restarted"

  log "The source is paused, and nothing alerts"
  kubectl -n "$namespace" patch postgressource "$source_name" --type merge -p '{"spec":{"state":"Stopped"}}' >/dev/null
  change "while the source is paused"
  expect_none_for 240 "as the source was paused"
  kubectl -n "$namespace" patch postgressource "$source_name" --type merge -p '{"spec":{"state":"Running"}}' >/dev/null
  wait_source_streaming "$namespace" "$source_name"
  wait_equal 3 "${steady[1]}"

  log "The sink is gone"
  # The provisioner brings its deployment back when it next looks.
  while true; do
    kubectl -n "$namespace" scale deployment/changeport-sink --replicas=0 >/dev/null 2>&1 || true
    sleep 3
  done &
  holder=$!
  for _ in $(seq 30); do
    [[ -z $(kubectl -n "$namespace" get pods -l app.kubernetes.io/name=changeport-sink -o name) ]] && break
    sleep 2
  done
  changed=$(date +%s)
  change "while the sink is gone"
  expect_fires "$changed"
  kill "$holder" 2>/dev/null || true
  wait "$holder" 2>/dev/null || true
  holder=""
  kubectl -n "$namespace" scale deployment/changeport-sink --replicas=1 >/dev/null
  wait_equal 3 "${steady[1]}"
  expect_quiet_again

  log "The source cannot read its database"
  pg -c "ALTER ROLE \"$role\" NOREPLICATION" \
    -c "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '$role' AND active_pid IS NOT NULL" >/dev/null
  changed=$(date +%s)
  change "while the source cannot read"
  expect_fires "$changed"
  pg -c "ALTER ROLE \"$role\" REPLICATION" >/dev/null
  wait_equal 5 "${steady[1]}"
  expect_quiet_again

  log "Kafka Connect is gone"
  while true; do
    kubectl -n "$namespace" delete pods -l strimzi.io/kind=KafkaConnect --force --grace-period=0 >/dev/null 2>&1 || true
    sleep 2
  done &
  holder=$!
  sleep 5
  changed=$(date +%s)
  change "while Kafka Connect is gone"
  expect_fires "$changed"
  # Longer than Strimzi takes to notice that no connector runs.
  sleep 300
  [[ -n $(firing max_over_time 60) ]] ||
    die "SnowflakeStreamBehind stopped firing while Kafka Connect is gone, the source $(kubectl -n "$namespace" get postgressource "$source_name" -o jsonpath='{.status.phase}: {.status.conditions[?(@.type=="Ready")].message}')"
  log "It still fires 5 minutes later"
  kill "$holder" 2>/dev/null || true
  wait "$holder" 2>/dev/null || true
  holder=""
  wait_source_streaming "$namespace" "$source_name"
  wait_equal 5 "${steady[1]}"
  expect_quiet_again
  kill "$METRICS_FORWARD" 2>/dev/null || true
fi

minutes=$((($(date +%s) - started) / 60))
awake=$(awake_minutes $((minutes + 5)))
log "Snowflake streaming test passed in $minutes minutes, the destination keeping the warehouse awake for about $awake of them"
