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
# administrators do, through the destination's role.
# Usage: start_snowflake_destination <namespace> <destination> <id> <source> <schema> <interval-seconds> <schema.table,...>
start_snowflake_destination() {
  local namespace=$1 destination=$2 id=$3 source=$4 schema=$5 interval=$6 tables=$7
  local table yaml_tables="" public_key="" address checked=""
  for table in ${tables//,/ }; do
    yaml_tables+="    - {schema: ${table%%.*}, name: ${table#*.}}"$'\n'
  done
  kubectl create --as system:serviceaccount:changeport:changeport-console -f - >/dev/null <<DESTINATION
apiVersion: changeport.io/v1alpha1
kind: SnowflakeDestination
metadata:
  name: $destination
  namespace: $namespace
spec:
  id: $id
  source: $source
  account: $SNOWFLAKE_ACCOUNT
  database: CHANGEPORT_TEST
  schema: $schema
  warehouse: CHANGEPORT_TEST_WH
  tables:
$yaml_tables  intervalSeconds: $interval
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
  echo "GRANT ROLE CHANGEPORT_RUN_$(tr '[:lower:]' '[:upper:]' <<<"$id") TO ROLE CHANGEPORT_TEST;" | go run ./cmd/snowflakesql -step run >/dev/null
  # The console's Check again, rather than waiting a minute for the retry.
  kubectl -n "$namespace" annotate snowflakedestination "$destination" --overwrite "changeport.io/check-requested=$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/dev/null
  for _ in $(seq 60); do
    checked=$(destination_field "$namespace" "$destination" '.status.conditions[?(@.type=="Checked")].status')
    [[ $checked == True ]] && break
    sleep 3
  done
  [[ $checked == True ]] ||
    die "destination $destination fails its checks: $(destination_field "$namespace" "$destination" '.status.conditions[?(@.type=="Checked")].message')"
  kubectl -n "$namespace" rollout status deployment/changeport-sink --timeout=5m >/dev/null ||
    die "the sink is not ready: $(kubectl -n "$namespace" describe pods -l app.kubernetes.io/name=changeport-sink | tail -20)"
}
