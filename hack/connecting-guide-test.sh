#!/usr/bin/env bash
# Tests the examples of the customer connection guide (site/content/docs/connecting.md)
# against a customer's cluster on kind: each language's program that writes,
# taken from the guide as it is written, sends a message to a topic, and the
# one that reads consumes it as a consumer group until Ctrl-C stops it, from
# outside the cluster through the load balancers, with the customer's
# credentials. The examples run unchanged: their containers trust the local
# CA, as customers' machines trust the public authorities that issue
# production certificates.
# Usage: hack/connecting-guide-test.sh [customer-id] (default demo)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:-demo}
guide="$ROOT/site/content/docs/connecting.md"
run_id="$(date +%s)-$RANDOM"
work=$(mktemp -d)
reader="guide-reader-$run_id"
cleanup() {
  docker rm -f "$reader" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

example() { doc_example "$guide" "$@"; }
kafka_tool() { docker run "${KAFKA_CLIENT[@]}" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}"; }

ensure_kubectl
pull_images "$JAVA_IMAGE" "$PYTHON_IMAGE" "$GO_IMAGE" "$NODE_IMAGE"
prepare_kafka_client "$customer" "$work"
write_local_ca "$work"
properties="$work/client.properties"
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$properties")
username=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$properties")
password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$properties")

# Runs a language's two examples in one container: the one that writes, then
# the one that reads, which gets Ctrl-C's signal once it has read the
# message. The container works on a copy of the examples, so that what it
# installs and builds, owned by the container's user, stays out of this
# machine's directories.
# Usage: run <language> <image> <setup> <write> <read>
run() {
  local language=$1 topic="guide-$1-$run_id" output="$work/$1.log" running status=0 read=false
  kafka_tool kafka-topics.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --create --topic "$topic" >/dev/null
  log "Running the guide's $language examples"
  # The reader takes the shell's place, as the container's signals reach
  # only its first process.
  docker run --name "$reader" "${KAFKA_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "KAFKA_USERNAME=$username" \
    -e "KAFKA_PASSWORD=$password" -e KAFKA_CLIENT_RACK=zone-a -e "TOPIC=$topic" -e PYTHONUNBUFFERED=1 -v "$work/$language:/example:ro" \
    --entrypoint sh "$2" -ec "cp -R /example /app && cd /app
      $3
      $4
      exec $5" >"$output" 2>&1 &
  running=$!
  for _ in $(seq 300); do
    grep -q "^$language consumed: hello from" "$output" && { read=true; break; }
    kill -0 "$running" 2>/dev/null || break
    sleep 1
  done
  [[ $read == true ]] || die "the guide's $language examples did not write a message and read it back:"$'\n'"$(cat "$output")"
  grep -q "^$language produced: hello from" "$output" || die "the guide's $language example does not say what it wrote:"$'\n'"$(cat "$output")"
  # It commits what it processed right after saying so.
  sleep 2
  # One that ignores it is killed, and fails below by its status.
  docker stop -s INT -t 30 "$reader" >/dev/null
  wait "$running" || status=$?
  # A JVM stopped by a signal says so in its status, however cleanly.
  [[ $status == 0 || ($language == java && $status == 130) ]] ||
    die "the guide's $language example that reads ended with status $status on Ctrl-C:"$'\n'"$(cat "$output")"
  grep -qx "$language stopped" "$output" || die "the guide's $language example that reads did not stop cleanly on Ctrl-C:"$'\n'"$(cat "$output")"
  # It committed what it processed, by itself rather than on a timer: its
  # group's offset is past the one message. It also left the group, which has
  # no member to wait for: Kafka's tool shows none as a dash.
  kafka_tool kafka-consumer-groups.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties \
    --describe --group "example-$language" >"$output" 2>&1
  awk -v topic="$topic" '$2 == topic && $4 == 1 && $6 == 0 && $7 == "-" { found = 1 } END { exit !found }' "$output" ||
    die "the guide's $language example committed no offset after processing, or is still in its group:"$'\n'"$(cat "$output")"
}

# Takes a language's two examples from the guide.
# Usage: take <language> <heading> <syntax> <file that reads> <file that writes>
take() {
  mkdir -p "$work/$1"
  example "### $2" "$3" "## Reading a topic" >"$work/$1/$4"
  example "### $2" "$3" "## Writing to a topic" >"$work/$1/$5"
  [[ -s $work/$1/$4 && -s $work/$1/$5 ]] || die "the guide lacks a $2 example that reads or one that writes"
}
take java Java java Read.java Write.java
take python Python python read.py write.py
take go Go go read.go write.go
take node Node.js js read.js write.js

# Java takes client.properties as it is, with its truststore lines on kind.
cp "$properties" "$work/java/client.properties"
container=$(docker create "$KAFKA_IMAGE")
docker cp -q "$container:/opt/kafka/libs/." "$work/java/libs/"
docker rm "$container" >/dev/null
run java "$JAVA_IMAGE" 'javac -cp "libs/*" Read.java Write.java' 'java -cp "libs/*:." Write' 'java -cp "libs/*:." Read'

run python "$PYTHON_IMAGE" "pip install -q --root-user-action=ignore --disable-pip-version-check confluent-kafka==$CONFLUENT_KAFKA_PYTHON
  $TRUST_LOCAL_CA" "python write.py" "python read.py"

# The modules are those go get names in the guide, without go mod tidy to
# add what it may lack. go run would keep the signal from the program it
# starts.
run go "$GO_IMAGE" "go mod init example 2>/dev/null
  go get github.com/twmb/franz-go/pkg/kgo@$FRANZ_GO github.com/twmb/franz-go/pkg/sasl/scram@$FRANZ_GO
  for program in read write; do
    go vet \$program.go
    go build -o \$program \$program.go
  done
  $TRUST_LOCAL_CA" ./write ./read

run node "$NODE_IMAGE" "npm install --loglevel=error --no-audit --no-fund @confluentinc/kafka-javascript@$CONFLUENT_KAFKA_JAVASCRIPT >/dev/null
  $TRUST_LOCAL_CA" "node write.js" "node read.js"

# The exactly-once example reads a message, writes it in capitals to
# another topic and commits its offset in the same transaction: the output
# reads back as committed, and the group's offset is past the input.
eos_in="guide-eos-in-$run_id" eos_out="guide-eos-out-$run_id"
for topic in "$eos_in" "$eos_out"; do
  kafka_tool kafka-topics.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --create --topic "$topic" >/dev/null
done
echo "order-1:hello from exactly once" | docker run -i "${KAFKA_CLIENT[@]}" --entrypoint /opt/kafka/bin/kafka-console-producer.sh "$KAFKA_IMAGE" \
  --bootstrap-server "$bootstrap" --command-config /config/client.properties --topic "$eos_in" \
  --property parse.key=true --property key.separator=: >/dev/null
mkdir -p "$work/eos"
example "### Read, process, write in Java" java >"$work/eos/ExactlyOnce.java"
cp "$properties" "$work/eos/client.properties"
cp -R "$work/java/libs" "$work/eos/libs"
log "Running the guide's exactly-once example"
if ! output=$(docker run "${KAFKA_CLIENT[@]}" -e "TOPIC=$eos_in" -e "OUTPUT_TOPIC=$eos_out" -v "$work/eos:/example:ro" "$JAVA_IMAGE" \
  sh -c 'cp -R /example /app && cd /app && javac -cp "libs/*" ExactlyOnce.java && java -cp "libs/*:." ExactlyOnce' 2>&1); then
  die "the guide's exactly-once example failed:"$'\n'"$output"
fi
grep -q "exactly once: processed 1" <<<"$output" || die "the guide's exactly-once example processed nothing:"$'\n'"$output"
output=$(kafka_tool kafka-console-consumer.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties \
  --topic "$eos_out" --from-beginning --isolation-level read_committed --max-messages 1 --timeout-ms 30000 2>/dev/null)
[[ $output == "HELLO FROM EXACTLY ONCE" ]] || die "the exactly-once example's output reads back as '$output', not committed in capitals"
output=$(kafka_tool kafka-consumer-groups.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties \
  --describe --group example-exactly-once 2>&1)
awk -v topic="$eos_in" '$2 == topic && $4 == 1 && $6 == 0 { found = 1 } END { exit !found }' <<<"$output" ||
  die "the exactly-once example committed no offset with its transaction:"$'\n'"$output"
kafka_tool kafka-topics.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --delete --topic "$eos_in" >/dev/null
kafka_tool kafka-topics.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --delete --topic "$eos_out" >/dev/null
kafka_tool kafka-consumer-groups.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --delete --group example-exactly-once >/dev/null

# The command line example lists the topics with Kafka's own tools, and
# prints a topic's messages until it is stopped, from the directory that
# holds client.properties, as the guide says.
example "### Command line" bash "## Reading a topic" >"$work/command-line.sh"
log "Running the guide's command line example"
output=$(docker run "${KAFKA_CLIENT[@]}" -e "KAFKA_BOOTSTRAP=$bootstrap" -e "TOPIC=guide-java-$run_id" -v "$work/command-line.sh:/command-line.sh:ro" \
  -w /config --entrypoint bash "$KAFKA_IMAGE" -c 'PATH=/opt/kafka/bin:$PATH; timeout -s INT 30 bash /command-line.sh' 2>&1) || true
grep -qx "guide-java-$run_id" <<<"$output" || die "the guide's command line example lists no topics:"$'\n'"$output"
grep -qx "hello from Java" <<<"$output" || die "the guide's command line example reads no messages:"$'\n'"$output"

# The guide's client.properties has the settings the console's has, in the
# same order; kind's adds only the local CA's truststore.
guide_keys=$(example "## Your connection details" properties | cut -d= -f1)
console_keys=$(grep -E '^[a-z.]+=' "$properties" | cut -d= -f1 | grep -v '^ssl\.truststore\.')
[[ $guide_keys == "$console_keys" ]] ||
  die "the guide's client.properties has $(tr '\n' ' ' <<<"$guide_keys")but the console's $(tr '\n' ' ' <<<"$console_keys")"

# The producers say acks=all and idempotence outright, and those whose
# clients pick another partition than Java's for a key are told to pick its.
for language in java python go node; do
  grep -Eqs '"?acks"?[,:] *"all"|kgo\.RequiredAcks\(kgo\.AllISRAcks\(\)\)' "$work/$language"/[Ww]rite.* ||
    die "the guide's $language example leaves acks to the client's default"
  [[ $language == go ]] || grep -Eqs 'enable\.idempotence"[,:] *("true"|true|True)' "$work/$language"/[Ww]rite.* ||
    die "the guide's $language example leaves idempotence to the client's default"
  [[ $language != python && $language != node ]] || grep -Eqs 'partitioner"?: "murmur2_random"' "$work/$language"/write.* ||
    die "the guide's $language example leaves the partitioner to the client's default"
done

# They committed by themselves rather than on a timer: consumers that commit
# on a timer also commit when they close, so the offsets alone cannot tell.
for language in java python go node; do
  grep -Eqs 'enable\.auto\.commit"[,:] *("false"|false|False)|kgo\.DisableAutoCommit\(\)' "$work/$language"/[Rr]ead.* ||
    die "the guide's $language example leaves automatic commits on"
done

# The examples leave a topic and a consumer group each behind.
for language in java python go node; do
  kafka_tool kafka-topics.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --delete --topic "guide-$language-$run_id" >/dev/null
  kafka_tool kafka-consumer-groups.sh --bootstrap-server "$bootstrap" --command-config /config/client.properties --delete --group "example-$language" >/dev/null
done
log "Connection guide test passed: the Java, Python, Go and Node.js examples write, read and stop cleanly, and the exactly-once example reads, processes and writes, on customer $customer's cluster"
