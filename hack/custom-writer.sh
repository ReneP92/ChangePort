#!/usr/bin/env bash
# Writes a topic of a custom source on kind as the source's program would,
# with the source's client.properties, such as one downloaded from the
# console: keyed Avro messages, their schemas registered through the
# registry gateway, from outside the cluster (cmd/customwriter). Standard
# input holds its commands, and it prints what it wrote.
# Usage: hack/custom-writer.sh <customer> <client.properties> <topic> [customwriter flags] <commands
# Example: echo "upsert 1 100" | hack/custom-writer.sh acme client.properties orders
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

customer=${1:?usage: hack/custom-writer.sh <customer> <client.properties> <topic> [customwriter flags]}
properties=${2:?usage: hack/custom-writer.sh <customer> <client.properties> <topic> [customwriter flags]}
topic=${3:?usage: hack/custom-writer.sh <customer> <client.properties> <topic> [customwriter flags]}
[[ -f $properties ]] || die "$properties does not exist"

ensure_kubectl
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$properties" "$work/client.properties"
user=$(sed -nE 's/.*username="([^"]+)".*/\1/p' "$properties")
password=$(sed -nE 's/.*password="([^"]+)".*/\1/p' "$properties")
bootstrap=$(sed -n 's/^bootstrap.servers=//p' "$properties")
[[ -n $user && -n $password && -n $bootstrap ]] || die "$properties has no bootstrap address, user or password"
(cd "$ROOT" && GOOS=linux GOARCH=$(docker version -f '{{.Server.Arch}}') CGO_ENABLED=0 go build -o "$work/customwriter" ./cmd/customwriter)
kafka_client_container "$customer" "$work"
prepare_registry_client "$customer" "$work" >&2
# A source's user reaches the registry gateway a little after its password
# is made, and its customer's first source brings up the registry itself.
wait_registry_gateway_rolled "$customer"
wait_registry_sign_in "$user" "$password"
docker run -i "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint /config/customwriter "$KAFKA_IMAGE" \
  -bootstrap "$bootstrap" -ca /config/ca.crt -user "$user" -password "$password" \
  -registry "https://$REGISTRY_HOST" -topic "$topic" "${@:4}"
