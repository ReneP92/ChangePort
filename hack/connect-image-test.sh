#!/usr/bin/env bash
# Checks that the Kafka Connect image (images/connect) loads its plugins:
# Kafka's own plugin tool, run from the image, must find Debezium's Postgres
# connector and Apicurio's Avro converter in /opt/kafka/plugins, loadable and
# at the versions the image's labels name. The converter, with the settings
# a source's connector gives it, must also survive a schema registry that
# leaves a request unanswered: without a time limit, one lost answer stops a
# source for good while Kafka Connect says that it runs (docs/cdc.md). And our
# own converter and transform must write numerics as Debezium does, but for the
# NaNs and infinities on which it stops a source.
# Usage: hack/connect-image-test.sh [image] (default changeport/connect:local)
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

image=${1:-$CONNECT_IMAGE}
debezium=$(docker image inspect -f '{{index .Config.Labels "io.changeport.debezium.version"}}' "$image")
[[ -n $debezium ]] || die "$image has no Debezium version label; is it the Connect image?"

log "Listing the plugins of $image"
plugins=$(docker run --rm --entrypoint /opt/kafka/bin/connect-plugin-path.sh "$image" \
  list --plugin-path /opt/kafka/plugins 2>/dev/null)

# Prints the plugin tool's line for a class: class, two aliases, version, type,
# loadable, and whether a service manifest declares it.
plugin() { awk -F'\t' -v class="$1" '$1 == class' <<<"$plugins"; }
expect() {
  local class=$1 type=$2 version=$3 line
  line=$(plugin "$class")
  [[ -n $line ]] || die "$image has no $class"
  IFS=$'\t' read -r _ _ _ found_version found_type loadable _ _ <<<"$line"
  [[ $found_type == "$type" && $loadable == true ]] || die "$class is not a loadable $type: $line"
  [[ -z $version || $found_version == "$version" ]] || die "$class is version $found_version, want $version"
}
expect io.debezium.connector.postgresql.PostgresConnector source "$debezium"
expect io.debezium.transforms.ExtractNewRecordState transformation "$debezium"
expect io.apicurio.registry.utils.converter.AvroConverter converter ""
expect io.changeport.connect.UnwritableNumerics transformation ""

log "Converting messages while the schema registry leaves requests unanswered"
work=$(mktemp -d)
container=$(docker create "$image")
trap 'docker rm "$container" >/dev/null; rm -rf "$work"' EXIT
docker cp -q "$container:/opt/kafka/plugins/apicurio-converter" "$work/converter"
docker cp -q "$container:/opt/kafka/plugins/debezium-connector-postgres" "$work/debezium"
docker cp -q "$container:/opt/kafka/libs" "$work/libs"
cp "$ROOT/hack/RegistryStallTest.java" "$ROOT/hack/UnwritableNumericsTest.java" "$work/"
sed -n 's/^ *value\.converter\.\(apicurio\.[^:]*\): */\1=/p' "$ROOT/internal/provisioning/testdata/kind-dev-sources.golden.yaml" |
  sort -u >"$work/converter.properties"
[[ -s $work/converter.properties ]] || die "the sources' golden file has no settings of the value converter"
jdk=$(sed -n 's/^FROM .*\(eclipse-temurin:[^ ]*\) AS plugins$/\1/p' "$ROOT/images/connect/Dockerfile")
pull_images "$jdk"
docker run --rm -v "$work:/work:ro" "$jdk" java -cp "/work/converter/*:/work/libs/*" \
  /work/RegistryStallTest.java /work/converter.properties ||
  die "the converter does not survive a schema registry that leaves requests unanswered"

log "Converting numerics, with NaNs and infinities among them"
docker run --rm -v "$work:/work:ro" "$jdk" java -cp "/work/debezium/*:/work/libs/*" /work/UnwritableNumericsTest.java ||
  die "numerics are not written as they should be"
log "Connect image test passed: $image has Debezium's Postgres connector $debezium and Apicurio's Avro converter, which neither a registry that does not answer nor a NaN can stop for good"
