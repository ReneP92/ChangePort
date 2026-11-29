#!/usr/bin/env bash
# Tests a Snowflake destination end to end on kind (docs/snowflake.md),
# against the Snowflake test account (README.md, Snowflake): it streams a
# Postgres CDC source of the stand-in database (deploy/base/source-postgres),
# makes a destination of it, and runs the setup SQL the console shows as the
# customer would, in a schema of the run's own. The provisioner then renders
# the sink on the customer's nodes, which merges the tables' existing rows,
# with the snapshot's repeats, into their warehouse tables; inserts,
# updates and deletes follow, deletes as marks. Its metrics reach
# VictoriaMetrics with the customer's labels, the agent sees the copy of its
# positions in the destination's consumer group, which the customer's
# credentials cannot reach, and deleting the destination removes all of the
# sink. Without the test account in the environment or .env, it skips.
# Usage: hack/snowflake-sink-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace=customer-$customer

for variable in SNOWFLAKE_ACCOUNT SNOWFLAKE_TEST_USER SNOWFLAKE_TEST_PRIVATE_KEY; do
  [[ -n ${!variable:-} ]] || export "$variable=$(dotenv_value "$variable")"
  if [[ -z ${!variable} ]]; then
    log "Snowflake sink test skipped: no $variable in the environment or .env (README.md, Snowflake)"
    exit 0
  fi
done

source_name="lake-$RANDOM"
source_id=$(random_string a-z0-9 6)
password=$(random_string A-Za-z0-9 32)
tables=public.customers,public.orders
# The account tests' sweep drops the users, roles and network policies of
# destinations named run, and the RUN_ schemas, that a crashed run leaves
# (internal/snowflake/account_test.go).
destination=run
destination_id=$(random_string a-z0-9 6)
schema="RUN_KIND_$(tr '[:lower:]' '[:upper:]' <<<"$destination_id")"
group="changeport.sink.$destination"
marker="sink-$RANDOM"
# Rows of the test's own, apart from those hack/cdc-test.sh writes.
first_id=920001
work=$(mktemp -d)

ensure_kubectl
pg() { kubectl -n source-postgres exec -i deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -qtA "$@"; }
cdcsql() { go run ./cmd/cdcsql -source "$source_name" -id "$source_id" "$@"; }
snowflakesql() { go run ./cmd/snowflakesql -destination "$destination" -id "$destination_id" -schema "$schema" "$@"; }
# Runs SQL from stdin on the test account as its test user.
snowflake() { go run ./cmd/snowflakesql -step run; }
field() { kubectl -n "$namespace" get "$1" "$2" -o jsonpath="{$3}" 2>/dev/null; }
kafka() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" --bootstrap-server "$bootstrap" "${@:2}"; }
# The sink's objects, which exist only while the customer has a destination.
sink_objects() {
  kubectl -n "$namespace" get deployment,kafkauser,networkpolicy,role,rolebinding,serviceaccount \
    -l changeport.io/part=cdc -o name 2>/dev/null | grep -F /changeport-sink || true
}
cleanup() {
  # shellcheck disable=SC2181 # the exit status of the script, on EXIT
  if (($? != 0)); then
    local out="$ROOT/diagnostics/$destination-$destination_id"
    mkdir -p "$out"
    kubectl -n "$namespace" get snowflakedestination "$destination" -o yaml >"$out/destination.yaml" 2>&1 || true
    kubectl -n "$namespace" logs deploy/changeport-sink --tail=-1 >"$out/sink.log" 2>&1 || true
    log "Kept destination $destination and the sink's logs in diagnostics/$destination-$destination_id"
    keep_source_diagnostics "$namespace" "$source_name"
  fi
  kubectl -n "$namespace" delete snowflakedestination "$destination" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  { snowflakesql -step cleanup && echo "DROP SCHEMA IF EXISTS CHANGEPORT_TEST.\"$schema\";"; } | snowflake >/dev/null 2>&1 || true
  kubectl -n "$namespace" delete postgressource "$source_name" --ignore-not-found --timeout=3m >/dev/null 2>&1 || true
  cdcsql -step cleanup -tables "$tables" | pg >/dev/null 2>&1 || true
  pg -c "DELETE FROM orders WHERE id >= $first_id; DELETE FROM customers WHERE id >= $first_id" >/dev/null 2>&1 || true
  local topic
  for topic in "$source_name.public.customers" "$source_name.public.orders"; do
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
[[ -z $(sink_objects) ]] || die "customer $customer has a sink before its first destination: $(sink_objects)"

log "Snowflake sink test for customer $customer: streaming source $source_name"
cdcsql -step role -password "$password" | pg
cdcsql -step tables -tables "$tables" | pg
create_source_as_console "$namespace" "$source_name" "$source_id" "$password" "$tables" 3600000
for _ in $(seq 150); do
  [[ $(field postgressource "$source_name" .status.phase) == Streaming ]] && break
  sleep 4
done
[[ $(field postgressource "$source_name" .status.phase) == Streaming ]] ||
  die "source $source_name is not streaming after 10 minutes: $(field postgressource "$source_name" '.status.conditions[?(@.type=="Ready")].message')"

# The console has no destinations yet: the platform makes it, as the
# console will.
log "Creating destination $destination of $source_name in schema $schema"
kubectl create -f - >/dev/null <<DESTINATION
apiVersion: changeport.io/v1alpha1
kind: SnowflakeDestination
metadata:
  name: $destination
  namespace: $namespace
spec:
  id: $destination_id
  source: $source_name
  account: $SNOWFLAKE_ACCOUNT
  database: CHANGEPORT_TEST
  schema: $schema
  warehouse: CHANGEPORT_TEST_WH
  tables:
    - {schema: public, name: customers}
    - {schema: public, name: orders}
  intervalSeconds: 60
DESTINATION
for _ in $(seq 30); do
  public_key=$(field snowflakedestination "$destination" .status.publicKey)
  [[ -n $public_key ]] && break
  sleep 2
done
[[ -n $public_key ]] || die "destination $destination has no public key after a minute"

# The sink signs in from the same address as this machine, through the
# kind nodes' NAT, and so does the provisioner's checks.
address=$(echo "SELECT CURRENT_IP_ADDRESS();" | snowflake)
log "Running the destination's setup SQL as the customer would, letting in $address"
snowflakesql -step setup -public-key "$public_key" -address "$address" | snowflake >/dev/null
# The test user reads the warehouse tables as the customer's administrators
# do, whose role the setup SQL grants the destination's (SYSADMIN).
echo "GRANT ROLE CHANGEPORT_RUN_$(tr '[:lower:]' '[:upper:]' <<<"$destination_id") TO ROLE CHANGEPORT_TEST;" | snowflake >/dev/null
# The console's Check again, rather than waiting a minute for the retry.
kubectl -n "$namespace" annotate snowflakedestination "$destination" --overwrite "changeport.io/check-requested=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
for _ in $(seq 60); do
  [[ $(field snowflakedestination "$destination" '.status.conditions[?(@.type=="Checked")].status') == True ]] && break
  sleep 3
done
[[ $(field snowflakedestination "$destination" '.status.conditions[?(@.type=="Checked")].status') == True ]] ||
  die "destination $destination fails its checks: $(field snowflakedestination "$destination" '.status.conditions[?(@.type=="Checked")].message')"

# On kind, which has no nodes of a customer's own (EKS's are checked in
# internal/provisioning's tests), the sink keeps off the brokers' nodes.
log "The sink comes up, off the brokers' nodes"
kubectl -n "$namespace" rollout status deployment/changeport-sink --timeout=5m >/dev/null ||
  die "the sink is not ready: $(kubectl -n "$namespace" describe pods -l app.kubernetes.io/name=changeport-sink | tail -20)"
sink_node=$(kubectl -n "$namespace" get pods -l app.kubernetes.io/name=changeport-sink -o jsonpath='{.items[0].spec.nodeName}')
broker_nodes=$(kubectl -n "$namespace" get pods -l "strimzi.io/cluster=$customer,strimzi.io/broker-role=true" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}')
[[ -n $sink_node && -n $broker_nodes ]] || die "found no node of the sink ('$sink_node') or of the brokers ('$broker_nodes')"
if grep -qxF "$sink_node" <<<"$broker_nodes"; then
  die "the sink runs on $sink_node beside a broker"
fi

# Prints a table's rows in Postgres and in its warehouse table, the
# warehouse's without those marked deleted, each ordered by ID: amounts in
# cents, as the two print decimals differently. Postgres's lower-case names
# land upper-case, as unquoted names are in Snowflake.
customers_sql="SELECT id, name, email FROM customers ORDER BY id"
orders_sql="SELECT id, customer_id, (amount * 100)::bigint, status FROM orders ORDER BY id"
warehouse_table() { field snowflakedestination "$destination" ".status.tables[?(@.name==\"$1\")].warehouseTable"; }
warehouse() {
  local table
  table="CHANGEPORT_TEST.\"$schema\".\"$(warehouse_table "$1")\""
  case $1 in
  customers) echo "SELECT ID, NAME, EMAIL FROM $table WHERE NOT _CHANGEPORT_DELETED ORDER BY ID;" ;;
  orders) echo "SELECT ID, CUSTOMER_ID, (AMOUNT * 100)::NUMBER, STATUS FROM $table WHERE NOT _CHANGEPORT_DELETED ORDER BY ID;" ;;
  esac | snowflake
}
postgres() {
  case $1 in
  customers) pg -F $'\t' -c "$customers_sql" ;;
  orders) pg -F $'\t' -c "$orders_sql" ;;
  esac
}
# Waits until a table's warehouse table holds the same rows as Postgres:
# the destination merges every minute.
wait_landed() {
  local table=$1 want got=""
  want=$(postgres "$table")
  for _ in $(seq 40); do
    got=$(warehouse "$table" 2>&1 || true)
    [[ $got == "$want" ]] && return
    sleep 6
  done
  die "the warehouse table of $table does not hold Postgres's rows after 4 minutes, but:"$'\n'"$(head -20 <<<"$got")"$'\n'"Postgres's and the warehouse's differ in:"$'\n'"$(diff <(echo "$want") <(echo "$got") | head -20)"
}
log "The tables' existing rows land, each once"
wait_landed customers
wait_landed orders
for table in customers orders; do
  state=$(field snowflakedestination "$destination" ".status.tables[?(@.name==\"$table\")].state")
  [[ $state == Merging ]] || die "table $table is $state, not Merging, once its rows landed"
done

log "Inserts, updates and deletes land, deletes as marks"
pg -c "INSERT INTO customers (id, name, email) VALUES ($first_id, '$marker-inserted', '$marker@example.com'), ($((first_id + 1)), '$marker-deleted', '$marker-2@example.com')"
pg -c "INSERT INTO orders (id, customer_id, amount) VALUES ($first_id, $first_id, 42.50)"
pg -c "UPDATE customers SET name = '$marker-updated' WHERE id = $first_id"
pg -c "UPDATE orders SET status = 'shipped' WHERE id = 1"
pg -c "DELETE FROM customers WHERE id = $((first_id + 1))"
wait_landed customers
wait_landed orders
deleted=$(echo "SELECT NAME FROM CHANGEPORT_TEST.\"$schema\".\"$(warehouse_table customers)\" WHERE ID = $((first_id + 1)) AND _CHANGEPORT_DELETED;" | snowflake)
[[ $deleted == "$marker-deleted" ]] || die "the deleted customer is not marked deleted with its last values: '$deleted'"

log "The sink's metrics reach VictoriaMetrics with the customer's labels"
query="changeport_sink_rows_merged_total{tenant=\"$customer\", cluster=\"$customer\", destination=\"$destination\", table=\"public.customers\"}"
for _ in $(seq 24); do
  merged=$(metrics_query "$query")
  [[ ${merged:-0} -ge $(pg -c "SELECT count(*) FROM customers") ]] && break
  sleep 5
done
[[ ${merged:-0} -ge $(pg -c "SELECT count(*) FROM customers") ]] || die "VictoriaMetrics has $query = '${merged:-}', want every customer's row"

log "The agent sees the sink's copy of its positions in $group, which the customer cannot touch"
query="changeport_consumergroup_committed_offsets{tenant=\"$customer\", consumer_group=\"$group\", topic=\"$source_name.public.orders\"}"
for _ in $(seq 24); do
  committed=$(metrics_query "$query")
  [[ ${committed:-0} -gt 0 ]] && break
  sleep 5
done
[[ ${committed:-0} -gt 0 ]] || die "VictoriaMetrics has no committed offsets of $group: $query = '${committed:-}'"
described=$(kafka kafka-consumer-groups.sh --command-config /config/client.properties --describe --group "$group" 2>&1 || true)
grep -q GroupAuthorizationException <<<"$described" ||
  die "the customer's credentials may describe the sink's group $group:"$'\n'"$described"

log "Deleting the destination removes all of the sink"
kubectl -n "$namespace" delete snowflakedestination "$destination" --timeout=3m >/dev/null
for _ in $(seq 60); do
  [[ -z $(sink_objects) ]] && break
  sleep 3
done
[[ -z $(sink_objects) ]] || die "the sink outlives the customer's last destination: $(sink_objects)"
if kubectl -n "$namespace" get secret "changeport-snowflake-key-$destination" >/dev/null 2>&1; then
  die "the destination's key Secret outlives it"
fi
log "Snowflake sink test passed"
