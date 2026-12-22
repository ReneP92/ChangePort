#!/usr/bin/env bash
# Proves that every row lands in Snowflake exactly once through failures and
# restarts, the way a customer would see it (CHA-100, docs/snowflake.md,
# Testing), on kind against the Snowflake test account (README.md,
# Snowflake). A writer in the stand-in database
# (deploy/base/source-postgres) inserts, updates and deletes rows of two
# tables of the run's own throughout, in small transactions, deleting rows
# and inserting some of them again; a Postgres CDC source streams them from
# its snapshot on, and a destination lands them every minute. Meanwhile:
# - the sink is killed while a batch loads into Snowflake, and again while
#   one commits, inside its transaction, each checked against Snowflake's
#   query history;
# - the Kafka Connect worker crashes, and then the customer's broker, each
#   until the source's changes reach Kafka again;
# - Snowflake refuses the sink's connections for a minute, which the
#   Snowflake driver rides out by trying again.
# Once the writer stops, each warehouse table must equal its source table,
# compared row by row: no row lost, none twice, and marked deleted every
# row deleted while the source streamed and no row Postgres kept. It prints how long the run took and how long the
# destination kept the warehouse awake, which decides its credits.
# With PARTITIONS above 1, each table's topic is made with that many
# partitions before the source starts, which Debezium's producer then
# spreads the keys over, as a custom source's topic may be (CHA-112): every
# partition must land exactly once, and the warehouse rows come from all.
# Without the test account in the environment or .env, it skips.
# Usage: [PARTITIONS=n] hack/snowflake-exactly-once-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
# shellcheck source=snowflake-lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/snowflake-lib.sh"

customer=${1:-demo}
namespace=customer-$customer
partitions=${PARTITIONS:-1}

if ! snowflake_test_account; then
  log "Snowflake exactly-once test skipped: no $SNOWFLAKE_MISSING in the environment or .env (README.md, Snowflake)"
  exit 0
fi

started=$(date +%s)
source_name="once-$RANDOM"
source_id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
# The run's own tables: two the source streams, and two it does not, which
# steer the writer and list the rows it deleted.
accounts="once_accounts_$source_id"
events="once_events_$source_id"
control="once_control_$source_id"
gone="once_gone_$source_id"
writer_procedure="once_write_$source_id"
tables="public.$accounts,public.$events"
# Enough accounts that changing them all makes batches that take seconds
# to load and merge, long enough to kill the sink in.
seed_accounts=120000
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
work=$(mktemp -d)
writer=""
refusal=()

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$source_id" "$@"; }
# Runs SQL from stdin on the test account as its test user.
snowflake() { go run ./cmd/snowflakesql -step run; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
table_state() { destination_field "$namespace" "$destination" ".status.tables[?(@.name==\"$1\")].$2"; }
warehouse_table() { echo "CHANGEPORT_TEST.\"$schema\".\"$(table_state "$1" warehouseTable)\""; }
sink_pod() { kubectl -n "$namespace" get pods -l app.kubernetes.io/name=changeport-sink -o jsonpath='{.items[0].metadata.name}'; }
# Tells the writer to stop, and waits up to a minute for it; a writer that
# does not stop is ended in Postgres, which fails this.
stop_writer() {
  pg -c "UPDATE $control SET stop = true" >/dev/null 2>&1 || true
  for _ in $(seq 60); do
    kill -0 "$writer" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$writer" 2>/dev/null; then
    pg -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'CALL $writer_procedure%'" >/dev/null 2>&1 || true
    kill "$writer" 2>/dev/null || true
    wait "$writer" 2>/dev/null || true
    writer=""
    return 1
  fi
  wait "$writer"
  local status=$?
  writer=""
  return "$status"
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  if (($? != 0)); then
    local out="$ROOT/diagnostics/$destination-$destination_id"
    mkdir -p "$out"
    kubectl -n "$namespace" get snowflakedestination "$destination" -o yaml >"$out/destination.yaml" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --tail=-1 >"$out/sink.log" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --previous --tail=-1 >"$out/sink-previous.log" 2>&1 || true
    cp "$work"/*.rows "$out/" 2>/dev/null || true
    log "Kept destination $destination, the sink's logs and the tables' rows in diagnostics/$destination-$destination_id"
    keep_source_diagnostics "$namespace" "$source_name"
  fi
  local rule
  for rule in "${refusal[@]}"; do
    # shellcheck disable=SC2086 # the rule's words are iptables' arguments
    docker exec "$refusal_node" iptables -w -D FORWARD $rule 2>/dev/null || true
  done
  if [[ -n $writer ]]; then
    stop_writer || true
  fi
  kubectl -n "$namespace" delete snowflakedestination "$destination" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  { go run ./cmd/snowflakesql -step cleanup -destination "$destination" -id "$destination_id" -schema "$schema" &&
    echo "DROP SCHEMA IF EXISTS CHANGEPORT_TEST.\"$schema\";"; } | snowflake >/dev/null 2>&1 || true
  delete_source_subjects "$namespace" "$source_name"
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "$tables" | pg >/dev/null 2>&1 || true
  pg -c "DROP PROCEDURE IF EXISTS $writer_procedure; DROP TABLE IF EXISTS $accounts, $events, $control, $gone" >/dev/null 2>&1 || true
  local topic
  for topic in "$source_name.public.$accounts" "$source_name.public.$events"; do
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

log "Snowflake exactly-once test for customer $customer: tables $accounts and $events, in topics of $partitions partitions"
# The writer runs until told to stop, each step a transaction of its own:
# 20 events inserted and one deleted, about 60 accounts updated, and every
# few steps an account inserted, an older one deleted, or a deleted one
# inserted again with new values. Asked for a bulk change, it updates every
# account in one transaction.
pg >/dev/null <<SQL
CREATE TABLE $accounts (id bigint PRIMARY KEY, balance numeric(14,2) NOT NULL, version integer NOT NULL, note text);
CREATE TABLE $events (id bigint PRIMARY KEY, account_id bigint NOT NULL, amount numeric(10,2) NOT NULL, at timestamp(6) NOT NULL);
CREATE TABLE $control (stop boolean NOT NULL, bulk integer NOT NULL, steps bigint NOT NULL);
CREATE TABLE $gone (tbl text NOT NULL, id bigint NOT NULL, step bigint NOT NULL);
INSERT INTO $control VALUES (false, 0, 0);
INSERT INTO $accounts SELECT g, g % 1000 + 0.5, 1, 'seed' FROM generate_series(1, $seed_accounts) g;
INSERT INTO $events SELECT g, g % $seed_accounts + 1, g % 500 / 4.0, timestamp '2026-01-01 00:00:00.123456' + g * interval '1 second' FROM generate_series(1, 20000) g;
CREATE PROCEDURE $writer_procedure() LANGUAGE plpgsql AS \$\$
DECLARE
  i bigint := 0;
  c record;
BEGIN
  LOOP
    SELECT * INTO c FROM $control;
    EXIT WHEN c.stop;
    i := i + 1;
    IF c.bulk > 0 THEN
      UPDATE $accounts SET balance = balance + 1, version = version + 1, note = 'bulk ' || c.bulk;
      UPDATE $control SET bulk = 0;
    END IF;
    INSERT INTO $events SELECT 1000000 + i * 20 + k, (i * 7919 + k) % $seed_accounts + 1, (i + k) % 997 / 4.0,
      timestamp '2026-06-01 00:00:00' + i * interval '1.000001 second' FROM generate_series(0, 19) k;
    UPDATE $accounts SET balance = balance + i % 7 + 0.25, version = version + 1, note = 'step ' || i WHERE id % 2003 = i % 2003;
    IF i > 50 THEN
      DELETE FROM $events WHERE id = 1000000 + (i - 50) * 20 + i % 20;
      INSERT INTO $gone VALUES ('events', 1000000 + (i - 50) * 20 + i % 20, i);
    END IF;
    IF i % 10 = 0 THEN
      INSERT INTO $accounts VALUES (1000000 + i, 0, 1, 'new ' || i);
    END IF;
    IF i % 10 = 3 AND i > 30 THEN
      DELETE FROM $accounts WHERE id = 1000000 + i - 23;
      INSERT INTO $gone VALUES ('accounts', 1000000 + i - 23, i);
    END IF;
    IF i % 30 = 7 AND i > 60 THEN
      INSERT INTO $accounts VALUES (1000000 + i - 37, 42.42, 1, 'back ' || i);
    END IF;
    UPDATE $control SET steps = i;
    COMMIT;
    PERFORM pg_sleep(0.1);
  END LOOP;
END
\$\$;
SQL
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "$tables" | pg
if ((partitions > 1)); then
  # Made with the settings the source gives the topics it makes.
  for table in "$accounts" "$events"; do
    kafka kafka-topics.sh --command-config /config/client.properties --create --topic "$source_name.public.$table" --partitions "$partitions" \
      --config cleanup.policy=delete --config retention.ms=3600000 --config local.retention.ms=3600000 >/dev/null
  done
fi
create_source_as_console "$namespace" "$source_name" "$source_id" "$password" "$tables" 3600000
# From before the snapshot, which copies the tables while they change.
pg -c "CALL $writer_procedure()" >/dev/null &
writer=$!
wait_source_streaming "$namespace" "$source_name"
# The rows deleted from here on were deleted while the source streamed,
# after its slot began keeping changes: their deletes must land.
streaming_step=$(pg -c "SELECT steps FROM $control")

log "Creating destination $destination of $source_name in schema $schema"
start_snowflake_destination "$namespace" "$destination" "$destination_id" "$source_name" "$schema" 60 "$tables"
for _ in $(seq 60); do
  [[ $(table_state "$accounts" state) == Merging && $(table_state "$events" state) == Merging ]] && break
  sleep 5
done
[[ $(table_state "$accounts" state) == Merging && $(table_state "$events" state) == Merging ]] ||
  die "the tables are $(table_state "$accounts" state) and $(table_state "$events" state), not Merging, after 5 minutes: $(table_state "$accounts" message) $(table_state "$events" message)"
kill -0 "$writer" 2>/dev/null || die "the writer stopped: $(pg -c "SELECT steps FROM $control") steps"

# Waits, up to about 3 minutes, until the destination's user runs a query
# of a type, such as COPY, and prints its ID, or nothing. It polls in
# Snowflake, so that the sink is killed within a second of it starting: a
# batch's COPY takes about a second, and its transaction, sent as one
# MULTI_STATEMENT request, about three.
running_query() {
  echo "EXECUTE IMMEDIATE \$\$ DECLARE q STRING DEFAULT ''; BEGIN FOR i IN 1 TO 600 DO SELECT COALESCE(MAX(QUERY_ID), '') INTO :q FROM TABLE(CHANGEPORT_TEST.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => '$user', RESULT_LIMIT => 100)) WHERE EXECUTION_STATUS = 'RUNNING' AND QUERY_TYPE = '$1'; IF (q <> '') THEN RETURN q; END IF; CALL SYSTEM\$WAIT(200, 'MILLISECONDS'); END FOR; RETURN ''; END; \$\$;" |
    snowflake
}
# Finds the sink's pod, its container and its process on its node, which
# kill_sink kills.
find_sink() {
  sink=$(sink_pod)
  sink_node=$(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.spec.nodeName}')
  sink_container=$(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.status.containerStatuses[0].containerID}')
  sink_container=${sink_container#containerd://}
  sink_restarts=$(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.status.containerStatuses[0].restartCount}')
  sink_pid=$(docker exec "$sink_node" crictl inspect --output go-template --template '{{.info.pid}}' "$sink_container")
  [[ $sink_pid =~ ^[0-9]+$ ]] || die "found no process of the sink's container $sink_container on $sink_node: '$sink_pid'"
}
# Seconds since the epoch by this machine's clock, which keeps to
# Snowflake's within milliseconds, unlike a Docker VM's.
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
# Kills the sink's process outright, as a crash or the OOM killer would,
# rather than deleting its pod, which would let it stop in order; it kills
# the process only while it is still the one find_sink found, in the sink's
# container, and sets killed_at to a time after the kill.
kill_sink() {
  docker exec "$sink_node" sh -c "grep -q '$sink_container' /proc/$sink_pid/cgroup && kill -KILL $sink_pid" ||
    die "the sink's process $sink_pid on $sink_node was gone before it could be killed"
  killed_at=$(now)
}
# Waits until Kubernetes has started the killed sink again.
wait_sink_back() {
  for _ in $(seq 60); do
    [[ $(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.status.containerStatuses[0].restartCount}') -gt $sink_restarts &&
      $(kubectl -n "$namespace" get pod "$sink" -o jsonpath='{.status.containerStatuses[0].ready}') == true ]] && return
    sleep 3
  done
  die "the sink did not come back within 3 minutes of being killed"
}
# Asks the writer for a bulk change, waits until the sink runs a query of
# a type while landing it, and kills the sink then; tries again, up to
# five times, until Snowflake's query history says the query was still
# running when the sink was killed: running still, or ended after the
# kill, by Snowflake's clock and this machine's.
kill_sink_during() {
  local type=$1 what=$2 query result status ended
  for attempt in 1 2 3 4 5; do
    find_sink
    pg -c "UPDATE $control SET bulk = bulk + $attempt" >/dev/null
    query=$(running_query "$type")
    [[ -n $query ]] || die "the sink ran no $type within 3 minutes of a change of every account"
    kill_sink
    result=$(echo "SELECT EXECUTION_STATUS, COALESCE(DATE_PART(EPOCH_NANOSECOND, END_TIME) / 1e9, 0) FROM TABLE(CHANGEPORT_TEST.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => '$user', RESULT_LIMIT => 1000)) WHERE QUERY_ID = '$query';" | snowflake)
    read -r status ended <<<"$result"
    [[ -n $status && $ended =~ ^[0-9.]+$ ]] || die "Snowflake's query history has no $type $query: '$result'"
    wait_sink_back
    if [[ $status == RUNNING ]] || awk -v ended="$ended" -v killed="$killed_at" 'BEGIN { exit !(ended + 0 == 0 || ended + 0 > killed + 0) }'; then
      log "The sink was killed while its $type $query ran ($what); Snowflake ended that query as $status"
      return
    fi
    log "The sink's $type $query ended before the sink was killed; again"
  done
  die "could not kill the sink while it ran a $type in five tries"
}

log "The sink is killed while a batch loads, and comes back"
kill_sink_during COPY "loading a batch, outside its transaction"
log "The sink is killed while a batch commits, inside its transaction, and comes back"
kill_sink_during MULTI_STATEMENT "committing a batch, inside its transaction"

# The latest offset of the events table's topic, which the writer adds to
# every step: once it grows after a crash, the source streams again.
events_end() {
  kafka kafka-get-offsets.sh --command-config /config/client.properties --topic "$source_name.public.$events" 2>/dev/null |
    awk -F: '{ sum += $3 } END { print sum + 0 }'
}
# Crashes a pod of the customer's namespace and waits until its successor
# is ready and the source's changes reach Kafka again.
crash() {
  local pod=$1 uid=""
  local old
  old=$(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.metadata.uid}')
  kubectl -n "$namespace" delete pod "$pod" --grace-period=0 --force >/dev/null 2>&1
  for _ in $(seq 100); do
    uid=$(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
    [[ -n $uid && $uid != "$old" &&
      $(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null) == True ]] && break
    sleep 3
  done
  [[ -n $uid && $uid != "$old" &&
    $(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null) == True ]] ||
    die "$pod is not ready 5 minutes after it crashed"
  local before after=0
  before=$(events_end)
  for _ in $(seq 60); do
    after=$(events_end)
    ((after > before)) && return
    sleep 5
  done
  die "the source's changes do not reach Kafka 5 minutes after $pod crashed: the topic of $events ends at $after"
}

log "The Kafka Connect worker crashes, and the source streams again"
connect=$(kubectl -n "$namespace" get pods -l strimzi.io/kind=KafkaConnect -o jsonpath='{.items[0].metadata.name}')
[[ -n $connect ]] || die "found no Kafka Connect worker in $namespace"
crash "$connect"

log "The customer's broker crashes, and the source streams again"
crash "$(kubectl -n "$namespace" get pods -l "strimzi.io/cluster=$customer,strimzi.io/broker-role=true" -o jsonpath='{.items[0].metadata.name}')"

# Rejects the sink's connections to Snowflake on its node, which reach it
# over the internet on port 443; the Kubernetes API, Kafka and the schema
# registry it reaches on other ports. The Snowflake driver tries refused
# requests again for minutes, so a minute's refusal slows the catch-ups
# without failing them; the rule's counters show it refused the sink.
log "Snowflake refuses the sink's connections for a minute"
pod=$(sink_pod)
refusal_node=$(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.spec.nodeName}')
pod_ip=$(kubectl -n "$namespace" get pod "$pod" -o jsonpath='{.status.podIP}')
refusal=("-s $pod_ip -p tcp --dport 443 -m comment --comment changeport-$source_name -j REJECT --reject-with tcp-reset")
# shellcheck disable=SC2086 # the rule's words are iptables' arguments
docker exec "$refusal_node" iptables -w -I FORWARD 1 ${refusal[0]}
sleep 60
refused=$(docker exec "$refusal_node" iptables -w -L FORWARD -v -x -n | awk -v tag="changeport-$source_name" 'index($0, "/* " tag " */") { print $1 }')
# shellcheck disable=SC2086 # the rule's words are iptables' arguments
docker exec "$refusal_node" iptables -w -D FORWARD ${refusal[0]}
refusal=()
[[ $refused =~ ^[0-9]+$ && $refused -gt 0 ]] || die "the sink did not try to reach Snowflake while it refused it: the rule rejected '$refused' packets"
log "Snowflake refused $refused packets of the sink"

log "The writer stops after $(pg -c "SELECT steps FROM $control") steps"
sleep 30
kill -0 "$writer" 2>/dev/null || die "the writer stopped early: $(pg -c "SELECT steps FROM $control") steps"
stop_writer || die "the writer failed, or did not stop within a minute"

# Each table's rows as text, ordered by ID, in Postgres and in its
# warehouse table, the warehouse's without those marked deleted: amounts in
# cents, as the two print decimals differently, and timestamps to the
# microsecond. Postgres's lower-case names land upper-case.
rows_pg() {
  case $1 in
  "$accounts") echo "SELECT id || ':' || (balance * 100)::bigint || ':' || version || ':' || coalesce(note, 'NULL') FROM $accounts" ;;
  "$events") echo "SELECT id || ':' || account_id || ':' || (amount * 100)::bigint || ':' || to_char(at, 'YYYY-MM-DD HH24:MI:SS.US') FROM $events" ;;
  esac
}
rows_sf() {
  case $1 in
  "$accounts") echo "SELECT ID || ':' || (BALANCE * 100)::NUMBER || ':' || VERSION || ':' || COALESCE(NOTE, 'NULL') FROM $(warehouse_table "$1") WHERE NOT _CHANGEPORT_DELETED" ;;
  "$events") echo "SELECT ID || ':' || ACCOUNT_ID || ':' || (AMOUNT * 100)::NUMBER || ':' || TO_CHAR(AT, 'YYYY-MM-DD HH24:MI:SS.FF6') FROM $(warehouse_table "$1") WHERE NOT _CHANGEPORT_DELETED" ;;
  esac
}
# A table's row count and the MD5 of its rows, which the two databases
# compute alike, to wait on without reading every row each time.
digest_pg() { pg -c "SELECT count(*) || ' ' || md5(coalesce(string_agg(r, E'\\n' ORDER BY id), '')) FROM ($(rows_pg "$1" | sed 's/ FROM / AS r, id FROM /')) t"; }
digest_sf() { printf '%s\n' "SELECT COUNT(*) || ' ' || MD5(COALESCE(LISTAGG(R, '\\n') WITHIN GROUP (ORDER BY ID), '')) FROM ($(rows_sf "$1" | sed 's/ FROM / AS R, ID FROM /'));" | snowflake; }

log "Each warehouse table ends equal to its source table, row by row"
for table in "$accounts" "$events"; do
  want=$(digest_pg "$table")
  got=""
  for _ in $(seq 50); do
    got=$(digest_sf "$table" 2>&1 || true)
    [[ $got == "$want" ]] && break
    sleep 6
  done
  pg -c "$(rows_pg "$table") ORDER BY id" >"$work/$table.postgres.rows"
  echo "$(rows_sf "$table") ORDER BY ID;" | snowflake >"$work/$table.snowflake.rows"
  if ! cmp -s "$work/$table.postgres.rows" "$work/$table.snowflake.rows"; then
    die "the warehouse table of $table ($got) differs from Postgres's ($want) 5 minutes after the writer stopped, in:"$'\n'"$(diff "$work/$table.postgres.rows" "$work/$table.snowflake.rows" | head -20)"
  fi
  log "$table: $(wc -l <"$work/$table.postgres.rows" | tr -d ' ') rows, each once"
  twice=$(echo "SELECT COUNT(*) - COUNT(DISTINCT ID) FROM $(warehouse_table "$table");" | snowflake)
  [[ $twice == 0 ]] || die "the warehouse table of $table holds $twice rows twice"
  # Rows the writer deleted and did not insert again: the warehouse table
  # marks no other row deleted, and all those deleted once the source
  # streamed. Those deleted before its slot kept changes never reached
  # Kafka, so their warehouse table may never have had them.
  kind=${table#once_}
  kind=${kind%_"$source_id"}
  pg -c "SELECT DISTINCT id FROM $gone WHERE tbl = '$kind' AND id NOT IN (SELECT id FROM $table)" | sort >"$work/$table.gone.rows"
  pg -c "SELECT DISTINCT id FROM $gone WHERE tbl = '$kind' AND step > $streaming_step AND id NOT IN (SELECT id FROM $table)" | sort >"$work/$table.gone-since.rows"
  echo "SELECT ID FROM $(warehouse_table "$table") WHERE _CHANGEPORT_DELETED;" | snowflake | sort >"$work/$table.deleted.rows"
  wrongly=$(comm -23 "$work/$table.deleted.rows" "$work/$table.gone.rows")
  [[ -z $wrongly ]] || die "the warehouse table of $table marks rows deleted that Postgres did not delete: $(head -5 <<<"$wrongly" | xargs)"
  missed=$(comm -23 "$work/$table.gone-since.rows" "$work/$table.deleted.rows")
  [[ -z $missed ]] || die "the warehouse table of $table does not mark these rows, deleted in Postgres, deleted: $(head -5 <<<"$missed" | xargs)"
  [[ -s $work/$table.gone-since.rows ]] || die "the writer deleted no rows of $table while the source streamed"
  log "$table: $(wc -l <"$work/$table.deleted.rows" | tr -d ' ') rows marked deleted, $(wc -l <"$work/$table.gone-since.rows" | tr -d ' ') of them deleted while the source streamed"
  landed=$(echo "SELECT COUNT(DISTINCT _CHANGEPORT_PARTITION) FROM $(warehouse_table "$table");" | snowflake)
  [[ $landed == "$partitions" ]] || die "the warehouse table of $table holds rows of $landed of its topic's $partitions partitions"
done

# How long the destination kept the warehouse awake: its queries on the
# warehouse, each keeping it up for the minute it waits before it suspends
# (README.md, Snowflake), joined where they overlap. An extra-small
# warehouse uses a credit an hour awake; the test's own queries mostly fall
# within these.
minutes=$((($(date +%s) - started) / 60))
awake=$(echo "WITH Q AS (SELECT START_TIME AS S, DATEADD('second', 60, END_TIME) AS E FROM TABLE(CHANGEPORT_TEST.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => '$user', END_TIME_RANGE_START => DATEADD('minute', -$((minutes + 5)), CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000)) WHERE WAREHOUSE_SIZE IS NOT NULL), M AS (SELECT S, E, MAX(E) OVER (ORDER BY S ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS P FROM Q), G AS (SELECT S, E, SUM(IFF(P IS NULL OR S > P, 1, 0)) OVER (ORDER BY S ROWS UNBOUNDED PRECEDING) AS I FROM M) SELECT ROUND(SUM(D) / 60) FROM (SELECT DATEDIFF('second', MIN(S), MAX(E)) AS D FROM G GROUP BY I);" | snowflake)
log "Snowflake exactly-once test passed in $minutes minutes, the destination keeping the warehouse awake for about $awake of them"
