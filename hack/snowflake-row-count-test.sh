#!/usr/bin/env bash
# Proves what the row counts of a Snowflake destination promise (CHA-142,
# docs/snowflake.md, Row counts), on kind against the Snowflake test account
# (README.md, Snowflake), with tables of the run's own in the stand-in
# database (deploy/base/source-postgres):
# - while they are written to, tables with integer, UUID, German text and
#   two-column keys match whenever an admin has them checked, without one
#   count that differs at first;
# - a row deleted by hand in Snowflake, and one added, are each found, with
#   their number, their range of keys and a saved copy, and alert the
#   customer and the operators at the same time, until a resync ends both;
# - a partition dropped, detached, attached and truncated each give a known
#   difference, which alerts nobody, and a row deleted by hand after that
#   alerts;
# - a table whose policy hides its rows is not checked, and says what to add.
# With SOAK=<minutes>, it then checks the tables under load for as long, half
# of it streaming and half in batches, while the sink, Kafka Connect and the
# broker are killed in turn every few minutes, and fails at one count that
# differs. With LOAD=<million rows>, it counts a table of as many while
# other tables' changes land, and prints how long its pieces took and what the sink held.
# Without the test account in the environment or .env, it skips.
# Usage: [SOAK=minutes] [LOAD=millions] hack/snowflake-row-count-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=snowflake-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/snowflake-lib.sh"

customer=${1:-demo}
namespace=customer-$customer
LOAD=${LOAD:-0} SOAK=${SOAK:-0}

if ! snowflake_test_account; then
  log "Snowflake row count test skipped: no $SNOWFLAKE_MISSING in the environment or .env (README.md, Snowflake)"
  exit 0
fi

started=$(date +%s)
source_name="count-$RANDOM"
source_id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
role="changeport_${source_name//-/_}_$source_id"
by_int="count_${source_id}_int" by_uuid="count_${source_id}_uuid" by_text="count_${source_id}_text" by_pair="count_${source_id}_pair"
written=("$by_int" "$by_uuid" "$by_text" "$by_pair")
partitioned=()
for what in drop detach attach truncate; do partitioned+=("parts_${source_id}_$what"); done
all=("${written[@]}" "${partitioned[@]}")
big="count_${source_id}_big"
((LOAD == 0)) || all+=("$big")
tables=$(printf 'public.%s,' "${all[@]}")
tables=${tables%,}
writer_procedure="count_write_$source_id"
# Named run, for the account tests' sweep, as in snowflake-exactly-once-test.sh.
destination=run
destination_id=$(random_string a-z0-9 6)
upper_id=$(tr '[:lower:]' '[:upper:]' <<<"$destination_id")
schema="RUN_KIND_$upper_id"
user="CHANGEPORT_RUN_$upper_id"
console="system:serviceaccount:changeport:changeport-console"
work=$(mktemp -d)
writers=() sampler="" activity="" follower=""

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$source_id" "$@"; }
snowflake() { "$work/snowflakesql" -step run; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
table_state() { destination_field "$namespace" "$destination" ".status.tables[?(@.name==\"$1\")].$2"; }
# Prints what a jq expression gives of a table's row check.
# Usage: row_check <table> <expression>
row_check() {
  kubectl -n "$namespace" get snowflakedestination "$destination" -o json 2>/dev/null |
    jq -r --arg table "$1" "[.status.tables[]? | select(.name == \$table).rowCheck][0] // {} | $2"
}
in_snowflake() { echo "CHANGEPORT_TEST.\"$schema\".\"$1\""; }
warehouse_table() { in_snowflake "$(tr '[:lower:]' '[:upper:]' <<<"$1")"; }
stop_writer() {
  pg -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'CALL $writer_procedure%'" >/dev/null 2>&1 || true
  local pid
  for pid in "${writers[@]}"; do wait "$pid" 2>/dev/null || true; done
  writers=()
}
# Keeps the sink's log, whatever it restarts through, in $work/sink.log, some
# lines more than once.
follow_sink() {
  while true; do
    "$KUBECTL_BIN" --context "$KUBE_CONTEXT" -n "$namespace" logs deploy/changeport-sink --previous --tail=-1 2>/dev/null || true
    "$KUBECTL_BIN" --context "$KUBE_CONTEXT" -n "$namespace" logs deploy/changeport-sink --follow --tail=-1 2>/dev/null || true
    sleep 1
  done >>"$work/sink.log" &
  follower=$!
}
stop_following() {
  [[ -n $follower ]] || return 0
  kill "$follower" 2>/dev/null || true
  pkill -P "$follower" 2>/dev/null || true
  follower=""
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  if (($? != 0)); then
    local out="$ROOT/diagnostics/$destination-$destination_id"
    mkdir -p "$out"
    kubectl -n "$namespace" get snowflakedestination "$destination" -o yaml >"$out/destination.yaml" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --tail=-1 >"$out/sink.log" 2>&1 || true
    cp "$work/sink.log" "$out/sink-followed.log" 2>/dev/null || true
    log "Kept destination $destination and the sink's logs in diagnostics/$destination-$destination_id"
    keep_source_diagnostics "$namespace" "$source_name"
  fi
  local pid table
  for pid in "$sampler" "$activity" "${METRICS_FORWARD:-}"; do
    [[ -z $pid ]] || kill "$pid" 2>/dev/null || true
  done
  stop_following
  stop_writer
  kubectl -n "$namespace" delete snowflakedestination "$destination" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  { "$work/snowflakesql" -step cleanup -destination "$destination" -id "$destination_id" -schema "$schema" &&
    echo "DROP SCHEMA IF EXISTS CHANGEPORT_TEST.\"$schema\";"; } | snowflake >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "$tables" | pg >/dev/null 2>&1 || true
  pg -c "DROP PROCEDURE IF EXISTS $writer_procedure; DROP TABLE IF EXISTS $(tr ' ' ',' <<<"${all[*]}"), ${partitioned[1]}_1, ${big}_2" >/dev/null 2>&1 || true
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

# Asks the sink for something of tables at once, as the console does for an
# admin (internal/console/destinations.go), and sets asked to the request.
# Usage: ask <row-check|resync> <table>...
ask() {
  local what=$1 table annotation="{"
  shift
  asked=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  # A request of the same second as the last one would be taken for it.
  [[ $asked != "${last_asked:-}" ]] || { sleep 1; asked=$(date -u +%Y-%m-%dT%H:%M:%SZ); }
  last_asked=$asked
  for table in "$@"; do annotation+="\"public.$table\":\"$asked\","; done
  kubectl -n "$namespace" annotate --as "$console" snowflakedestination "$destination" --overwrite "changeport.io/$what-requested=${annotation%,}}" >/dev/null
}
# Waits up to seconds until a table's row check answers the last request.
wait_answer() {
  local table=$1 seconds=$2 start=$SECONDS state
  until state=$(row_check "$table" "\"\(.requestedAt) \(.running // \"done\")\"") && [[ $state == "$asked done" ]]; do
    ((SECONDS - start < seconds)) || die "the row check of $table, asked for at $asked, is not done after $seconds seconds: $(row_check "$table" tojson)"
    sleep 1
  done
}
# Waits until the check asked for of each table has a result, and its
# difference, Snowflake's rows less Postgres's.
# Usage: expect_answer <Match|Known|Differs> <difference> <table>...
expect_answer() {
  local want=$1 difference=$2 table got
  shift 2
  for table in "$@"; do
    wait_answer "$table" 240
    got=$(row_check "$table" '"\(.result) \((.snowflake // 0) - (.postgres // 0)) \(.notChecked // "")"')
    [[ $got == "$want $difference " ]] || die "the row check of $table says \"$got\", want $want with $difference"
  done
}
# Has tables checked, and waits for the same result of each.
# Usage: expect_counts <Match|Known|Differs> <difference> <table>...
expect_counts() {
  ask row-check "${@:3}"
  expect_answer "$@"
}
# Fails if a count differed, even one that did not when counted again, by the
# sink's log since it was followed.
expect_no_difference() {
  grep -q "the destination's engine starts.*$destination" "$work/sink.log" || die "the sink's log was not kept"
  ! grep "row counts differ" "$work/sink.log" || die "a table's row counts differed"
}
# The answer to a query of the metrics store, its first value, or nothing.
metric() {
  curl -sf "http://127.0.0.1:$METRICS_PORT/api/v1/query" --data-urlencode "query=$1" | jq -r '.data.result[0].value[1] // ""' ||
    die "VictoriaMetrics does not answer"
}
# The two alerts of differing rows, as vmalert records them.
both_alerts="alertname=~\"SnowflakeRowCountsDiffer|SnowflakeRowsLostOrExtra\", tenant=\"$customer\", destination=\"$destination\""
# Waits until the customer's and the operators' alerts both fire, for the
# same rows and since the same moment.
expect_alerts() {
  local start=$SECONDS
  until [[ $(metric "count(ALERTS{$both_alerts, alertstate=\"firing\"})") == 2 ]]; do
    ((SECONDS - start < 180)) || die "the customer's and the operators' alerts do not both fire after 3 minutes"
    sleep 5
  done
  log "Both alerts fire, seen after $((SECONDS - start)) seconds"
  [[ $(metric "max(ALERTS_FOR_STATE{$both_alerts}) - min(ALERTS_FOR_STATE{$both_alerts})") == 0 ]] ||
    die "the customer's and the operators' alerts began at different times"
}
expect_quiet() {
  local start=$SECONDS
  while [[ -n $(metric "max(max_over_time(ALERTS{$both_alerts}[45s]))") ]]; do
    ((SECONDS - start < 300)) || die "the alerts of differing rows still fire after 5 minutes"
    sleep 5
  done
}
# Runs the writers, each in a session of its own, until stop_writer.
start_writers() {
  local n
  for n in 1 2; do
    pg -c "CALL $writer_procedure($n)" >/dev/null 2>&1 &
    writers+=("$!")
  done
}

log "Snowflake row count test for customer $customer: ${#all[@]} tables of source $source_name"
# A count's first piece takes 10,000 rows.
rows=30000
((SOAK == 0)) || rows=200000
pg >/dev/null <<SQL
CREATE TABLE $by_int (id bigint PRIMARY KEY, note text);
CREATE TABLE $by_uuid (id uuid PRIMARY KEY, note text);
CREATE TABLE $by_text (id text COLLATE "de-x-icu" PRIMARY KEY, note text);
CREATE TABLE $by_pair (region integer, item text COLLATE "de-x-icu", note text, PRIMARY KEY (region, item));
CREATE FUNCTION pg_temp.word(n bigint) RETURNS text LANGUAGE sql AS \$\$ SELECT (ARRAY['Straße','strasse','Äpfel','apfel','Öl','Zebra','zebra','_','ß','1'])[1 + n % 10] || ' ' || n \$\$;
INSERT INTO $by_int SELECT n, 'first' FROM generate_series(1, $rows) n;
INSERT INTO $by_uuid SELECT md5(n::text)::uuid, 'first' FROM generate_series(1, $rows) n;
INSERT INTO $by_text SELECT pg_temp.word(n), 'first' FROM generate_series(1, $rows) n;
INSERT INTO $by_pair SELECT n % 50, pg_temp.word(n), 'first' FROM generate_series(1, $rows) n;
SQL
for table in "${partitioned[@]}"; do
  pg -c "CREATE TABLE $table (id bigint PRIMARY KEY, note text) PARTITION BY RANGE (id);
    CREATE TABLE ${table}_1 PARTITION OF $table FOR VALUES FROM (0) TO (100);
    CREATE TABLE ${table}_2 PARTITION OF $table FOR VALUES FROM (100) TO (200);
    INSERT INTO $table SELECT n, 'first' FROM generate_series(0, 199) n" >/dev/null
done
if ((LOAD > 0)); then
  pg -c "CREATE TABLE $big (id bigint PRIMARY KEY, amount integer NOT NULL, note text) PARTITION BY RANGE (id);
    CREATE TABLE ${big}_1 PARTITION OF $big FOR VALUES FROM (-100) TO (1);
    INSERT INTO $big SELECT -n, n, 'first' FROM generate_series(0, 99) n" >/dev/null
  # Attached as a partition later, the rows need not pass through Kafka,
  # which takes half an hour and more disk than a kind cluster has. Written
  # before the source has a slot, they do not outgrow the WAL it may keep.
  log "Filling a partition of $LOAD million rows"
  pg -c "CREATE TABLE ${big}_2 (id bigint PRIMARY KEY, amount integer NOT NULL, note text)" \
    -c "INSERT INTO ${big}_2 SELECT n, n % 1000, 'row ' || n FROM generate_series(1, $LOAD * 1000000::bigint) n" \
    -c "VACUUM ANALYZE ${big}_2" >/dev/null
fi
# Each writer, until it is stopped, changes, deletes and adds rows of every
# table in a transaction, some of which roll back; the first commits quickly,
# and the second keeps each open for 2 seconds, longer than a piece of a
# count takes. Neither touches the first half of the rows, which the test
# changes by hand.
pg >/dev/null <<SQL
CREATE PROCEDURE $writer_procedure(writer integer) LANGUAGE plpgsql AS \$\$
DECLARE
  words text[] := ARRAY['Straße','strasse','Äpfel','apfel','Öl','Zebra','zebra','_','ß','1'];
  i bigint := (extract(epoch FROM clock_timestamp()) * 100)::bigint;
  n bigint; added bigint; word text;
BEGIN
  LOOP
    i := i + 1;
    FOR c IN 1..5 LOOP
      n := $rows / 2 + (random() * ($rows / 2 - 1))::bigint;
      word := words[1 + n % 10] || ' ' || n;
      IF c <= 3 THEN
        UPDATE $by_int SET note = 'changed ' || i WHERE id = n;
        UPDATE $by_uuid SET note = 'changed ' || i WHERE id = md5(n::text)::uuid;
        UPDATE $by_text SET note = 'changed ' || i WHERE id = word;
        UPDATE $by_pair SET note = 'changed ' || i WHERE region = n % 50 AND item = word;
      ELSE
        DELETE FROM $by_int WHERE id = n;
        DELETE FROM $by_uuid WHERE id = md5(n::text)::uuid;
        DELETE FROM $by_text WHERE id = word;
        DELETE FROM $by_pair WHERE region = n % 50 AND item = word;
      END IF;
      added := i * 100 + c * 10 + writer;
      word := words[1 + i % 10] || ' ' || added;
      INSERT INTO $by_int VALUES (added, 'added');
      INSERT INTO $by_uuid VALUES (md5(added::text)::uuid, 'added');
      INSERT INTO $by_text VALUES (word, 'added');
      INSERT INTO $by_pair VALUES (i % 50, word, 'added');
    END LOOP;
    IF writer = 2 THEN PERFORM pg_sleep(2); END IF;
    IF i % 7 = 0 THEN ROLLBACK; ELSE COMMIT; END IF;
    PERFORM pg_sleep(0.1);
  END LOOP;
END
\$\$;
SQL
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "$tables" | pg
create_source_as_console "$namespace" "$source_name" "$source_id" "$password" "$tables" 3600000
wait_source_streaming "$namespace" "$source_name"
start_writers

log "Creating the destination $destination in schema $schema"
start_snowflake_destination "$namespace" "$destination" "$destination_id" "$source_name" "$schema" streaming "$tables"
follow_sink
start=$SECONDS
for table in "${all[@]}"; do
  until result=$(row_check "$table" .result) && [[ $result == Match ]]; do
    [[ -z $result || $result == null ]] || die "the first row check of $table says $(row_check "$table" tojson)"
    ((SECONDS - start < 900)) || die "$table was not checked 15 minutes after the destination began: $(row_check "$table" tojson)"
    sleep 2
  done
done
log "Each table was counted by itself once its copy had landed, and matches, $((SECONDS - start)) seconds later"

log "While they are written to, the tables match whenever they are checked"
for _ in 1 2; do expect_counts Match 0 "${written[@]}"; done
expect_no_difference

if ((SOAK > 0)); then
  log "For $SOAK minutes, the tables match while the sink, Kafka Connect and the broker are killed in turn"
  soak_from=$SECONDS matches=0 without=0 kills=0 killed_last=$SECONDS halfway=""
  while ((SECONDS - soak_from < SOAK * 60)); do
    if [[ -z $halfway ]] && ((SECONDS - soak_from >= SOAK * 30)); then
      halfway=1
      log "Half the time is over: from streaming to batches"
      kubectl -n "$namespace" patch snowflakedestination "$destination" --type merge -p '{"spec":{"mode":"Batch","intervalSeconds":60}}' >/dev/null
    fi
    ask row-check "${written[@]}"
    if ((SECONDS - killed_last >= 120)); then
      # Into a count rather than between two, half of the time.
      sleep $((RANDOM % 8))
      case $((kills++ % 3)) in
      0)
        log "Killing the sink"
        find_sink
        kill_sink
        ;;
      1)
        log "Killing Kafka Connect"
        kubectl -n "$namespace" delete pods -l strimzi.io/kind=KafkaConnect --force --grace-period=0 >/dev/null 2>&1
        ;;
      2)
        log "Killing the broker"
        kubectl -n "$namespace" delete pods -l strimzi.io/kind=Kafka,strimzi.io/broker-role=true --force --grace-period=0 >/dev/null 2>&1
        ;;
      esac
      killed_last=$SECONDS
    fi
    for table in "${written[@]}"; do
      wait_answer "$table" 900
      result=$(row_check "$table" "if .result != \"Match\" then .result elif .notChecked then \"none: \(.notChecked)\" elif .checkedAt >= \"$asked\" then \"Match\" else \"none: it began again\" end")
      case $result in
      Match) matches=$((matches + 1)) ;;
      none*)
        without=$((without + 1))
        log "The check of $table gave no result, ${result#none: }"
        ;;
      *) die "the row check of $table says $result" ;;
      esac
    done
    expect_no_difference
  done
  log "$matches checks matched, and $without gave no result, through $kills kills"
  ((matches > without)) || die "fewer checks matched than gave no result"
  kubectl -n "$namespace" patch snowflakedestination "$destination" --type merge -p '{"spec":{"mode":"Streaming"}}' >/dev/null
fi

if ((LOAD > 0)); then
  log "Attaching the partition of $LOAD million rows"
  pg -c "ALTER TABLE $big ATTACH PARTITION ${big}_2 FOR VALUES FROM (1) TO (MAXVALUE)" >/dev/null
  log "Counting them while the other tables' changes land"
  # New sessions of the source's role log how long each statement took.
  pg -c "ALTER ROLE \"$role\" SET log_min_duration_statement = 0" >/dev/null
  load_from=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  find_sink
  # shellcheck disable=SC2016 # expanded on the node
  docker exec "$sink_node" sh -c 'cg=/sys/fs/cgroup$(cut -d: -f3 "/proc/$1/cgroup" | sed "s#^/\.\./\.\.##"); while sleep 0.5; do
    echo $(($(cat "$cg/memory.current") - $(sed -n "s/^inactive_file //p" "$cg/memory.stat"))); done' sh "$sink_pid" >"$work/memory" 2>"$work/memory.err" &
  sampler=$!
  pg >"$work/open" 2>/dev/null <<<"SELECT coalesce(max(extract(epoch FROM clock_timestamp() - xact_start)), 0) FROM pg_stat_activity WHERE usename = '$role' AND backend_type = 'client backend' \\watch 0.5" &
  activity=$!
  ask row-check "$big"
  wait_answer "$big" 3600
  expect_answer Known $((LOAD * -1000000)) "$big"
  kill "$sampler" "$activity" 2>/dev/null || true
  sampler="" activity=""
  kubectl -n source-postgres logs deploy/postgres --since-time="$load_from" >"$work/postgres.log"
  # When each piece ended, in seconds of the day, and how many milliseconds
  # it took; the pieces alone take the snapshot they saw.
  awk '/ms  execute/ { split($2, t, ":"); at = t[1] * 3600 + t[2] * 60 + t[3]; match($0, /duration: [0-9.]+/); ms = substr($0, RSTART + 10, RLENGTH - 10) }
    /pg_current_snapshot/ && ms != "" { print at, ms; ms = "" }' "$work/postgres.log" >"$work/pieces"
  log "$(sort -n -k 2 "$work/pieces" | awk 'NR == 1 { from = to = $1 } { ms[NR] = $2; sum += $2 / 1000; if ($1 < from) from = $1; if ($1 > to) to = $1 }
    END { printf "%d pieces, half of them within %.0f ms and the slowest %.0f ms, busy for %.1f of %.1f seconds", NR, ms[int((NR + 1) / 2)], ms[NR], sum, to - from + ms[1] / 1000 }')"
  log "The role's longest open transaction was seen $(sort -n "$work/open" | tail -1) seconds old, and the sink held $(($(sort -n "$work/memory" | tail -1) >> 20)) MiB at most"
  pg -c "ALTER ROLE \"$role\" RESET log_min_duration_statement" >/dev/null
fi

log "A row deleted by hand in Snowflake, and one added, are each found"
metrics_port_forward
expect_quiet
echo "DELETE FROM $(warehouse_table "$by_int") WHERE ID = 17;
INSERT INTO $(warehouse_table "$by_uuid") SELECT * REPLACE ('00000000-0000-4000-8000-000000000017' AS ID) FROM $(warehouse_table "$by_uuid") WHERE ID = '$(pg -c "SELECT md5('18')::uuid")';" | snowflake >/dev/null
# Checks that a checked table says where its rows differ, in one range of
# keys, which holds the key, and with a copy of the warehouse table as it was.
# Usage: expect_found <table> <difference> <key>
expect_found() {
  local table=$1 difference=$2 key=$3 range saved
  range=$(row_check "$table" '.ranges | tojson')
  jq -e --argjson difference "$difference" --arg key "$key" \
    'def order: tonumber? // .; length == 1 and .[0].snowflake - .[0].postgres == $difference and
      (.[0].after == null or (.[0].after | order) < ($key | order)) and (.[0].to == null or ($key | order) <= (.[0].to | order))' <<<"$range" >/dev/null ||
    die "$table differs in $range, want one range by $difference with $key in it"
  saved=$(row_check "$table" .savedTable)
  [[ $saved != null && $(echo "SELECT COUNT(*) > 0 FROM $(in_snowflake "$saved");" | snowflake) == true ]] || die "$table has no saved copy: $saved"
  log "$table differs by $difference, in $range, and a copy is saved as $saved"
}
ask row-check "$by_int" "$by_uuid"
expect_answer Differs -1 "$by_int"
expect_found "$by_int" -1 17
expect_answer Differs 1 "$by_uuid"
expect_found "$by_uuid" 1 00000000-0000-4000-8000-000000000017
expect_alerts
[[ $(metric "sum(changeport_destination_row_difference{tenant=\"$customer\", destination=\"$destination\"})") == 2 ]] ||
  die "the metric does not say that 2 rows differ"

log "Both tables are resynced"
ask resync "$by_int" "$by_uuid"
resync_from=$SECONDS

log "Partitions dropped, detached, attached and truncated give known differences"
read -r dropped detached attached truncated <<<"${partitioned[*]}"
pg -c "DROP TABLE ${dropped}_1" \
  -c "ALTER TABLE $detached DETACH PARTITION ${detached}_1" \
  -c "CREATE TABLE ${attached}_3 (id bigint PRIMARY KEY, note text)" \
  -c "INSERT INTO ${attached}_3 SELECT n, 'attached' FROM generate_series(200, 249) n" \
  -c "ALTER TABLE $attached ATTACH PARTITION ${attached}_3 FOR VALUES FROM (200) TO (300)" \
  -c "TRUNCATE ${truncated}_1" >/dev/null
ask row-check "${partitioned[@]}"
expect_answer Known 100 "$dropped" "$detached" "$truncated"
expect_answer Known -50 "$attached"
# A change of a row Snowflake lacks lands it, and a deleted one is gone from
# both.
pg -c "UPDATE $attached SET note = 'changed' WHERE id = (SELECT min(id) FROM ${attached}_3)" \
  -c "DELETE FROM $attached WHERE id = (SELECT max(id) FROM ${attached}_3)" >/dev/null
expect_counts Known -48 "$attached"

log "A table whose policy hides its rows is not checked"
pg -c "ALTER TABLE $by_pair ENABLE ROW LEVEL SECURITY" >/dev/null
ask row-check "$by_pair"
wait_answer "$by_pair" 240
says=$(row_check "$by_pair" .notChecked)
[[ $says == *"CREATE POLICY"* && $(row_check "$by_pair" .result) == Match ]] ||
  die "$by_pair, its rows hidden by a policy, says \"$says\" and $(row_check "$by_pair" .result)"
log "It says: $says"

log "The resyncs end both differences and the alerts, which the known ones do not keep"
for table in "$by_int" "$by_uuid"; do
  until [[ $(row_check "$table" .result) == Match ]]; do
    ((SECONDS - resync_from < 600)) || die "$table does not match 10 minutes after its resync was asked for: $(table_state "$table" resync) $(row_check "$table" tojson)"
    sleep 2
  done
done
expect_quiet
[[ -z $(metric "max(max_over_time(changeport_destination_row_difference{tenant=\"$customer\", destination=\"$destination\", table=~\".*parts_.*\"}[15m]))") ]] ||
  die "a known difference counted as one to alert about"

log "A row deleted by hand after a known difference alerts"
echo "DELETE FROM $(warehouse_table "$dropped") WHERE ID = 150;" | snowflake >/dev/null
expect_counts Differs 99 "$dropped"
expect_alerts
kill "$METRICS_FORWARD" 2>/dev/null || true

minutes=$((($(date +%s) - started) / 60))
awake=$(awake_minutes $((minutes + 5)))
log "Snowflake row count test passed in $minutes minutes, the destination keeping the warehouse awake for about $awake of them"
