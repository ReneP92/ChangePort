# shellcheck shell=bash
# Helpers of the tests that land sources in the Snowflake test account
# (README.md, Snowflake), the destinations suite's. Source it after lib.sh.
# It is a file of its own so that changing lib.sh does not run that suite,
# which uses the test account's credits (hack/ci-changes.sh).

# Puts the Snowflake test account's variables (README.md, Snowflake) from
# .env into the environment, unless they are there, and fails, naming the
# first missing in SNOWFLAKE_MISSING, if one is in neither. With them, it
# checks the account's credits are capped as they should be, or dies.
snowflake_test_account() {
  local variable
  for variable in SNOWFLAKE_ACCOUNT SNOWFLAKE_TEST_USER SNOWFLAKE_TEST_PRIVATE_KEY; do
    [[ -n ${!variable:-} ]] || export "$variable=$(dotenv_value "$variable")"
    [[ -n ${!variable} ]] || {
      # shellcheck disable=SC2034 # used by the tests that source this file
      SNOWFLAKE_MISSING=$variable
      return 1
    }
  done
  check_snowflake_quota
}

# Prints a field of a SnowflakeDestination, by JSONPath without its braces.
# Usage: destination_field <namespace> <destination> <path>
destination_field() {
  kubectl -n "$1" get snowflakedestination "$2" -o jsonpath="{$3}" 2>/dev/null
}

# Creates a SnowflakeDestination of a streaming source in a schema of the
# test account, as the console's API does, as its service account
# (web/e2e/clerk/destinations.spec.ts runs that API), runs the setup SQL the
# console shows as the customer would, and waits until its checks pass and
# the sink runs. The test user reads the warehouse tables as the customer's
# administrators do, through the destination's role. A source named
# custom:<name> is a custom source, whose topics the destination delivers.
# Usage: start_snowflake_destination <namespace> <destination> <id> <source> <schema> <interval-seconds|streaming> <schema.table,...|topic,...>
start_snowflake_destination() {
  local namespace=$1 destination=$2 id=$3 source=$4 schema=$5 interval=$6 tables=$7
  local mode=Batch
  if [[ $interval == streaming ]]; then
    mode=Streaming interval=900
  fi
  local table delivers public_key="" address checked=""
  if [[ $source == custom:* ]]; then
    delivers="  customSource: ${source#custom:}"$'\n'"  topics:"$'\n'
    for table in ${tables//,/ }; do
      delivers+="    - \"$table\""$'\n'
    done
  else
    delivers="  source: $source"$'\n'"  tables:"$'\n'
    for table in ${tables//,/ }; do
      delivers+="    - {schema: ${table%%.*}, name: ${table#*.}}"$'\n'
    done
  fi
  kubectl create --as system:serviceaccount:changeport:changeport-console -f - >/dev/null <<DESTINATION
apiVersion: changeport.io/v1alpha1
kind: SnowflakeDestination
metadata:
  name: $destination
  namespace: $namespace
spec:
  id: $id
  account: $SNOWFLAKE_ACCOUNT
  database: CHANGEPORT_TEST
  schema: $schema
  warehouse: CHANGEPORT_TEST_WH
$delivers  mode: $mode
  intervalSeconds: $interval
DESTINATION
  for _ in $(seq 30); do
    public_key=$(destination_field "$namespace" "$destination" .status.publicKey)
    [[ -n $public_key ]] && break
    sleep 2
  done
  [[ -n $public_key ]] || die "destination $destination has no public key after a minute"

  # The sink signs in from the same address as this machine, through the
  # kind nodes' NAT, and so do the provisioner's checks.
  address=$(echo "SELECT CURRENT_IP_ADDRESS();" | go run ./cmd/snowflakesql -step run)
  log "Running the setup SQL of destination $destination as the customer would, letting in $address"
  go run ./cmd/snowflakesql -step setup -destination "$destination" -id "$id" -schema "$schema" -public-key "$public_key" -address "$address" |
    go run ./cmd/snowflakesql -step run >/dev/null
  # The setup SQL grants the destination's role to the customer's
  # administrators' (SYSADMIN).
  echo "GRANT ROLE CHANGEPORT_$(tr '[:lower:]-' '[:upper:]_' <<<"${destination}_$id") TO ROLE CHANGEPORT_TEST;" | go run ./cmd/snowflakesql -step run >/dev/null
  # The console's Check again, rather than waiting a minute for the retry.
  kubectl -n "$namespace" annotate snowflakedestination "$destination" --overwrite "changeport.io/check-requested=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
  for _ in $(seq 60); do
    checked=$(destination_field "$namespace" "$destination" '.status.conditions[?(@.type=="Checked")].status')
    [[ $checked == True ]] && break
    sleep 3
  done
  [[ $checked == True ]] ||
    die "destination $destination fails its checks: $(destination_field "$namespace" "$destination" '.status.conditions[?(@.type=="Checked")].message')"
  # The provisioner renders the sink once the destination lands, which a
  # rollout status would find missing.
  for _ in $(seq 60); do
    kubectl -n "$namespace" get deployment/changeport-sink >/dev/null 2>&1 && break
    sleep 2
  done
  kubectl -n "$namespace" rollout status deployment/changeport-sink --timeout=5m >/dev/null ||
    die "the sink is not ready: $(kubectl -n "$namespace" describe pods -l app.kubernetes.io/name=changeport-sink | tail -20)"
}

# The helpers below take the script's namespace, the destination's Snowflake
# user in user, whose queries the test role sees as the setup SQL grants it
# the destination's role, and a snowflake function that runs SQL from stdin
# as the test user. All but the first kill the destination's sink while it
# lands a batch.

# Prints how many of the last minutes the destination kept the warehouse
# awake: its queries on the warehouse, each keeping it up for the minute it
# waits before it suspends (README.md, Snowflake), joined where they
# overlap. An extra-small warehouse uses a credit an hour awake; a test's
# own queries mostly fall within these.
# Usage: awake_minutes <minutes>
awake_minutes() {
  # shellcheck disable=SC2154 # the sourcing script's user
  echo "WITH Q AS (SELECT START_TIME AS S, DATEADD('second', 60, END_TIME) AS E FROM TABLE(CHANGEPORT_TEST.INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(USER_NAME => '$user', END_TIME_RANGE_START => DATEADD('minute', -$1, CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000)) WHERE WAREHOUSE_SIZE IS NOT NULL), M AS (SELECT S, E, MAX(E) OVER (ORDER BY S ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS P FROM Q), G AS (SELECT S, E, SUM(IFF(P IS NULL OR S > P, 1, 0)) OVER (ORDER BY S ROWS UNBOUNDED PRECEDING) AS I FROM M) SELECT ROUND(SUM(D) / 60) FROM (SELECT DATEDIFF('second', MIN(S), MAX(E)) AS D FROM G GROUP BY I);" | snowflake
}

sink_pod() { kubectl -n "$namespace" get pods -l app.kubernetes.io/name=changeport-sink -o jsonpath='{.items[0].metadata.name}'; }

# Waits, up to about 3 minutes, until the destination's user runs a query
# of a type, such as COPY, and prints its ID, or nothing. It polls in
# Snowflake, so that the sink is killed within a second of it starting: a
# batch's COPY takes about a second, and its transaction, sent as one
# MULTI_STATEMENT request, about three.
running_query() {
  # shellcheck disable=SC2154 # the sourcing script's user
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
# Asks the writer for a bulk change, with the script's bulk_change, which
# takes the attempt; waits until the sink runs a query of a type while
# landing it, and kills the sink then; tries again, up to
# five times, until Snowflake's query history says the query was still
# running when the sink was killed: running still, or ended after the
# kill, by Snowflake's clock and this machine's.
kill_sink_during() {
  local type=$1 what=$2 query result status ended
  for attempt in 1 2 3 4 5; do
    find_sink
    bulk_change "$attempt"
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
