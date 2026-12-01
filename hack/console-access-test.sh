#!/usr/bin/env bash
# Tests the console's access to a customer's cluster on kind, the way the
# console will use it: from the changeport namespace, as the changeport-console
# service account and Kafka user. The service account may read exactly the
# Secrets the console needs in the customer's namespace, and its pods for the
# brokers' health, and nothing else. It changes Customers only to extend a
# trial or convert a customer, and to rename an environment, make it the
# default or protect it, for its admins. It makes trial requests and decides
# them through their status, but cannot change one. It manages Postgres
# sources, and may create their write-once password Secrets; it manages
# alert settings, and may create their receivers' write-once Secrets. It
# manages Snowflake destinations, but neither reads nor creates their keys. The
# admission policy changeport-console-secrets holds both to their form; the
# console may create no other Secret, and never read, change or delete one.
# Over the internal mTLS listener, the console user may create, describe and
# delete topics and list consumer groups, but neither produce nor consume,
# with or without a consumer group. The tail user, which the console reads messages as for
# admins, reads a topic without a consumer group, and may neither produce nor
# use a group. The offsets user, which the console moves consumer groups as
# for admins, commits a group's offsets, which the console user may not, and
# may neither produce nor create topics.
# Usage: hack/console-access-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
namespace="customer-$customer"
console="system:serviceaccount:changeport:changeport-console"
run_id="$(date +%s)-$RANDOM"
name="console-access-$run_id"
topic="console-access-$run_id"
work=$(mktemp -d)
cleanup() {
  kubectl -n changeport delete pod,secret -l "changeport.io/console-access-test=$run_id" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

ensure_kubectl

log "Console service account's access to the Secrets of customer $customer"
can_i() { kubectl auth can-i --as "$console" "$@" 2>/dev/null || true; }
for secret in changeport-console changeport-tail changeport-offsets "$customer-cluster-ca-cert" admin external-listener-tls; do
  [[ $(can_i -n "$namespace" get "secret/$secret") == yes ]] || die "the console cannot read secret $namespace/$secret"
done
# The brokers' pods, for their health.
for allowed in "-n $namespace get pods" "-n $namespace list pods"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i $allowed) == yes ]] || die "the console may not $allowed"
done
# Customers, which it watches, and creates and deletes for operators and
# admins; it may patch them, which the admission policy
# changeport-console-customers holds to a trial, the environment's name, the
# default and deletion protection.
for allowed in "get customers" "list customers" "watch customers" "create customers" "patch customers" "delete customers"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i $allowed) == yes ]] || die "the console may not $allowed"
done
for denied in "update customers" "patch customers --subresource=status" "delete namespaces" \
  "-n $namespace get secret/tiered-storage-credentials" "-n $namespace get secret/changeport-agent" \
  "-n $namespace list secrets" "-n $namespace create pods/exec" "-n $namespace get configmaps" \
  "-n $namespace delete pods" "-n kube-system list pods" "-n kube-system get secret/admin"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i $denied) == no ]] || die "the console may $denied"
done

# Patching a customer as the console, in a server-side dry run, which the
# admission policy checks; prints the API server's answer.
patch_customer_as_console() {
  kubectl patch customer "$customer" --as "$console" --type=merge --dry-run=server -o name -p "$1" 2>&1 || true
}
for change in '{"spec":{"displayName":"Not the customer"}}' '{"spec":{"clerkOrganizationID":"org_2evil"}}' \
  '{"spec":{"trial":{"endsAt":"2030-01-01T00:00:00Z"}}}' '{"metadata":{"finalizers":null}}'; do
  answer=$(patch_customer_as_console "$change")
  [[ $answer == *changeport-console-customers* ]] || die "the console could patch customer $customer with $change: $answer"
done
answer=$(patch_customer_as_console '{"spec":{"environment":"renamed","defaultEnvironment":true,"deletionProtection":true}}')
[[ $answer == "customer.changeport.io/$customer" ]] || die "the console could not rename, default or protect customer $customer's environment: $answer"

log "Console service account's access to trial requests"
# Users make them and operators decide them through the status; a request
# never changes once made.
for allowed in "get trialrequests" "list trialrequests" "create trialrequests" "delete trialrequests" \
  "update trialrequests --subresource=status"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i $allowed) == yes ]] || die "the console may not $allowed"
done
for denied in "update trialrequests" "patch trialrequests" "patch trialrequests --subresource=status"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i $denied) == no ]] || die "the console may $denied"
done

log "Console service account's access to Postgres sources and their password Secrets"
for verb in get list create update patch delete; do
  [[ $(can_i -n "$namespace" "$verb" postgressources) == yes ]] || die "the console may not $verb postgressources"
done
[[ $(can_i -n "$namespace" create secrets) == yes ]] || die "the console may not create the password Secrets of sources"
for denied in "get secret/postgres-password-app-a1b2c3" "list secrets" "update secrets" "patch secrets" "delete secrets" \
  "update postgressources --subresource=status" "delete kafkaconnectors"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i -n "$namespace" $denied) == no ]] || die "the console may $denied"
done
# Creates a Secret as the console in a server-side dry run, which admission
# policies check, and prints the API server's answer.
create_secret_as_console() {
  local secret_namespace=$1 secret_name=$2 type=$3 immutable=$4 data=$5
  kubectl create --as "$console" --dry-run=server -o name -f - 2>&1 <<YAML || true
apiVersion: v1
kind: Secret
metadata: { name: $secret_name, namespace: $secret_namespace }
type: $type
immutable: $immutable
data: $data
YAML
}
password="{password: $(printf 'P4ssword' | base64)}"
answer=$(create_secret_as_console "$namespace" "postgres-password-access-$run_id" changeport.io/postgres-password true "$password")
[[ $answer == "secret/postgres-password-access-$run_id" ]] || die "the console cannot create a source's password Secret: $answer"
refusals=(
  "$namespace|postgres-password-access-$run_id|Opaque|true|$password"
  "$namespace|postgres-password-access-$run_id|changeport.io/postgres-password|false|$password"
  "$namespace|admin-$run_id|changeport.io/postgres-password|true|$password"
  "$namespace|postgres-password-access-$run_id|changeport.io/postgres-password|true|{password: UA==, user: UA==}"
  "changeport|postgres-password-access-$run_id|changeport.io/postgres-password|true|$password"
  "kube-system|postgres-password-access-$run_id|changeport.io/postgres-password|true|$password"
)
for refusal in "${refusals[@]}"; do
  IFS='|' read -r secret_namespace secret_name type immutable data <<<"$refusal"
  answer=$(create_secret_as_console "$secret_namespace" "$secret_name" "$type" "$immutable" "$data")
  [[ $answer == *"changeport-console-secrets"*"denied request"* ]] ||
    die "the admission policy let the console create $secret_namespace/$secret_name ($type, immutable $immutable, data $data): $answer"
done

log "Console service account's access to alert settings and their receivers' Secrets"
for verb in get create update; do
  [[ $(can_i -n "$namespace" "$verb" alertsettings) == yes ]] || die "the console may not $verb alertsettings"
done
for denied in "delete alertsettings" "get secret/alert-receiver-webhook-a1b2c3d4" "-n metrics get secret/alertmanager-generated" \
  "-n metrics get configmaps"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i -n "$namespace" $denied) == no ]] || die "the console may $denied"
done
receiver="{value: $(printf 'https://alerts.example.com/' | base64)}"
answer=$(create_secret_as_console "$namespace" "alert-receiver-webhook-$run_id" changeport.io/alert-receiver true "$receiver")
[[ $answer == "secret/alert-receiver-webhook-$run_id" ]] || die "the console cannot create a receiver's Secret: $answer"
refusals+=(
  "$namespace|alert-receiver-webhook-$run_id|Opaque|true|$receiver"
  "$namespace|alert-receiver-webhook-$run_id|changeport.io/alert-receiver|false|$receiver"
  "$namespace|alertmanager-receivers|changeport.io/alert-receiver|true|$receiver"
  "$namespace|alert-receiver-webhook-$run_id|changeport.io/alert-receiver|true|$password"
  "$namespace|alert-receiver-webhook-$run_id|changeport.io/postgres-password|true|$receiver"
  "metrics|alert-receiver-webhook-$run_id|changeport.io/alert-receiver|true|$receiver"
)
for refusal in "${refusals[@]:6}"; do
  IFS='|' read -r secret_namespace secret_name type immutable data <<<"$refusal"
  answer=$(create_secret_as_console "$secret_namespace" "$secret_name" "$type" "$immutable" "$data")
  [[ $answer == *"changeport-console-secrets"*"denied request"* ]] ||
    die "the admission policy let the console create $secret_namespace/$secret_name ($type, immutable $immutable, data $data): $answer"
done

log "Console service account's access to Snowflake destinations, but not their keys"
for verb in get list create update patch delete; do
  [[ $(can_i -n "$namespace" "$verb" snowflakedestinations) == yes ]] || die "the console may not $verb snowflakedestinations"
done
for denied in "get secret/changeport-snowflake-key-lake" "update snowflakedestinations --subresource=status"; do
  # shellcheck disable=SC2086 # the words are separate arguments
  [[ $(can_i -n "$namespace" $denied) == no ]] || die "the console may $denied"
done
# The console cannot plant a key of its own for a destination.
key="{private-key.pem: $(printf 'not a key' | base64)}"
answer=$(create_secret_as_console "$namespace" "changeport-snowflake-key-access-$run_id" changeport.io/snowflake-key true "$key")
[[ $answer == *"changeport-console-secrets"*"denied request"* ]] ||
  die "the admission policy let the console create a destination's key Secret: $answer"
refusals+=("$namespace|changeport-snowflake-key-access-$run_id|changeport.io/snowflake-key|true|$key")
log "The console may create only its password and receiver Secrets: ${#refusals[@]} other Secrets refused"

log "Console Kafka user on the internal listener, from the changeport namespace"
# The pod runs where the console will, so it gets the certificates through a
# copy of the Secrets there.
kubectl -n "$namespace" get secret changeport-console -o jsonpath='{.data.user\.crt}' | base64 -d >"$work/user.crt"
kubectl -n "$namespace" get secret changeport-console -o jsonpath='{.data.user\.key}' | base64 -d >"$work/user.key"
kubectl -n "$namespace" get secret "$customer-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d >"$work/ca.crt"
kubectl -n "$namespace" get secret changeport-tail -o jsonpath='{.data.user\.crt}' | base64 -d >"$work/tail.crt"
kubectl -n "$namespace" get secret changeport-tail -o jsonpath='{.data.user\.key}' | base64 -d >"$work/tail.key"
kubectl -n "$namespace" get secret changeport-offsets -o jsonpath='{.data.user\.crt}' | base64 -d >"$work/offsets.crt"
kubectl -n "$namespace" get secret changeport-offsets -o jsonpath='{.data.user\.key}' | base64 -d >"$work/offsets.key"
bootstrap="$customer-kafka-bootstrap.$namespace.svc:9093"
# The pod's script: each step prints its output, then "step <name> <exit code>".
cat >"$work/run.sh" <<SCRIPT
set -u
bin=/opt/kafka/bin
cat /certs/user.key /certs/user.crt >/tmp/keystore.pem
cat >/tmp/console.properties <<PROPERTIES
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/certs/ca.crt
ssl.keystore.type=PEM
ssl.keystore.location=/tmp/keystore.pem
request.timeout.ms=5000
default.api.timeout.ms=15000
max.block.ms=15000
PROPERTIES
step() { name=\$1; shift; "\$@" 2>&1; echo "step \$name \$?"; }
step create \$bin/kafka-topics.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --create --topic $topic --partitions 1
step describe \$bin/kafka-topics.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --describe --topic $topic
step groups \$bin/kafka-consumer-groups.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --list
echo message | step produce \$bin/kafka-console-producer.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --topic $topic \\
  --producer-property enable.idempotence=false --producer-property acks=1
step consume \$bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --topic $topic --group $topic --from-beginning --max-messages 1 --timeout-ms 15000
# Without a group, reading meets the topic's Read ACL alone.
step read \$bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --topic $topic --partition 0 --offset earliest --max-messages 1 --timeout-ms 15000
# The tail user may read the topic, which holds nothing, as the console
# user's produce is refused; Kafka authorizes the read all the same.
cat /certs/tail.key /certs/tail.crt >/tmp/tail-keystore.pem
sed 's|/tmp/keystore.pem|/tmp/tail-keystore.pem|' /tmp/console.properties >/tmp/tail.properties
step tail-read \$bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --command-config /tmp/tail.properties --topic $topic --partition 0 --offset earliest --max-messages 1 --timeout-ms 10000
echo message | step tail-produce \$bin/kafka-console-producer.sh --bootstrap-server $bootstrap --command-config /tmp/tail.properties --topic $topic \\
  --producer-property enable.idempotence=false --producer-property acks=1
step tail-group \$bin/kafka-console-consumer.sh --bootstrap-server $bootstrap --command-config /tmp/tail.properties --topic $topic --group $topic-tail --from-beginning --max-messages 1 --timeout-ms 15000
# Moving a group, as the console does for admins: the console user may not,
# the offsets user may, and may neither produce nor create topics.
reset="--group $topic-offsets --topic $topic --reset-offsets --to-earliest --execute"
step console-reset \$bin/kafka-consumer-groups.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties \$reset
cat /certs/offsets.key /certs/offsets.crt >/tmp/offsets-keystore.pem
sed 's|/tmp/keystore.pem|/tmp/offsets-keystore.pem|' /tmp/console.properties >/tmp/offsets.properties
step offsets-reset \$bin/kafka-consumer-groups.sh --bootstrap-server $bootstrap --command-config /tmp/offsets.properties \$reset
echo message | step offsets-produce \$bin/kafka-console-producer.sh --bootstrap-server $bootstrap --command-config /tmp/offsets.properties --topic $topic \\
  --producer-property enable.idempotence=false --producer-property acks=1
step offsets-create \$bin/kafka-topics.sh --bootstrap-server $bootstrap --command-config /tmp/offsets.properties --create --topic $topic-offsets --partitions 1
step delete \$bin/kafka-topics.sh --bootstrap-server $bootstrap --command-config /tmp/console.properties --delete --topic $topic
SCRIPT
kubectl -n changeport create secret generic "$name" --from-file="$work/user.crt" --from-file="$work/user.key" \
  --from-file="$work/ca.crt" --from-file="$work/tail.crt" --from-file="$work/tail.key" \
  --from-file="$work/offsets.crt" --from-file="$work/offsets.key" --from-file="$work/run.sh" --dry-run=client -o yaml |
  kubectl label --local -f - "changeport.io/console-access-test=$run_id" -o yaml |
  kubectl apply -f - >/dev/null

kubectl -n changeport apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $name
  labels:
    changeport.io/console-access-test: "$run_id"
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: client
      image: $(content_tag "$KAFKA_IMAGE")
      command: [sh, /certs/run.sh]
      env:
        - name: LOG_DIR
          value: /tmp/kafka-logs
      volumeMounts:
        - { name: certs, mountPath: /certs, readOnly: true }
  volumes:
    - name: certs
      secret: { secretName: $name }
YAML
phase=""
for _ in $(seq 180); do
  phase=$(kubectl -n changeport get pod "$name" -o jsonpath='{.status.phase}')
  [[ $phase == Succeeded || $phase == Failed ]] && break
  sleep 1
done
[[ $phase == Succeeded ]] || die "pod changeport/$name did not finish (phase '${phase:-unknown}')"
kubectl -n changeport logs "$name" >"$work/output"

# Fails unless the pod's step exited with code 0 (want "ok"), reported no
# authorization error (want "authorized"), or reported an error matching
# pattern (want "refused").
expect() {
  local step=$1 want=$2 pattern=${3:-} output code
  # The step's output: the lines since the previous step's marker.
  output=$(awk -v step="$step" '/^step / { if ($2 == step) { printf "%s", buf; exit } buf = ""; next } { buf = buf $0 "\n" }' "$work/output")
  code=$(awk -v step="$step" '$1 == "step" && $2 == step { print $3 }' "$work/output")
  [[ -n $code ]] || die "step $step did not run:"$'\n'"$(cat "$work/output")"
  if [[ $want == ok && $code != 0 ]]; then
    die "the console user's $step failed with exit code $code:"$'\n'"$output"
  fi
  if [[ $want == authorized ]] && grep -Eq "AuthorizationException" <<<"$output"; then
    die "the console user's $step was not authorized:"$'\n'"$output"
  fi
  if [[ $want == refused ]]; then
    grep -Eq "$pattern" <<<"$output" || die "the console user's $step was not refused:"$'\n'"$output"
    log "Refused as expected: $step ($(grep -Eo "$pattern" <<<"$output" | head -1))"
  fi
}
# The producer runs without idempotence, so that the topic's Write ACL
# refuses it rather than the cluster's IdempotentWrite.
denied="TopicAuthorizationException|GroupAuthorizationException"
expect create ok
expect describe ok
expect groups ok
expect produce refused "$denied"
expect consume refused "$denied"
expect read refused "TopicAuthorizationException"
expect tail-read authorized
expect tail-produce refused "TopicAuthorizationException"
expect tail-group refused "GroupAuthorizationException"
expect console-reset refused "GroupAuthorizationException"
expect offsets-reset ok
expect offsets-produce refused "TopicAuthorizationException"
expect offsets-create refused "AuthorizationException"
expect delete ok
log "The console user created, described and deleted $topic and listed groups; producing and consuming were refused"
log "The tail user may read $topic without a group; producing and using a group were refused"
log "The offsets user moved a group on $topic, which the console user may not; producing and creating topics were refused"
log "Console access test passed for customer $customer"
