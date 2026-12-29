# shellcheck shell=bash
# Shared settings and helpers for the local development scripts. Source it.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"

# Pinned versions. The platform manifests' upstream files are pinned in
# deploy/upstream-files.txt. The kind node image follows the Kubernetes minor
# version of EKS (terraform/environments/*/variables.tf); images are listed
# at https://github.com/kubernetes-sigs/kind/releases/tag/v0.33.0
KIND_NODE_IMAGE=kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
KUBECTL_VERSION=v1.37.1
# The kube-apiserver and etcd the controller tests run against (envtest),
# matching the kind node image. setup-envtest verifies their checksums.
ENVTEST_K8S_VERSION=1.37.0
# Bun runs all TypeScript and React work in web/. The version must match
# packageManager in web/package.json, which CI installs from; ensure_bun
# checks that they agree.
BUN_VERSION=1.4.3
# Terraform formats, validates and tests terraform/, here and in CI.
TERRAFORM_VERSION=1.16.6

# The Changeport Kafka image from images/kafka, as named by
# internal/provisioning.KindPlatform. dev-up builds it and loads it into kind.
KAFKA_IMAGE=changeport/kafka:local
# The Kafka Connect image from images/connect, which runs the Postgres CDC
# sources (docs/cdc.md), as named by internal/provisioning.KindPlatform.
# dev-up builds it and loads it into kind.
CONNECT_IMAGE=changeport/connect:local
# The Kafka agent's image from images/agent, as named by
# internal/provisioning.KindPlatform. dev-up builds it and loads it into kind.
AGENT_IMAGE=changeport/agent:local
# The registry gateway's image from images/registry-gateway, as named by
# internal/provisioning.KindPlatform. dev-up builds it and loads it into kind.
REGISTRY_GATEWAY_IMAGE=changeport/registry-gateway:local
# The Snowflake sink's image from images/sink, as named by
# internal/provisioning.KindPlatform. dev-up builds it and loads it into kind.
SINK_IMAGE=changeport/sink:local
# The provisioner's image from images/provisioner, as named by
# deploy/base/provisioner. dev-up builds it and loads it into kind.
PROVISIONER_IMAGE=changeport/provisioner:local
# The console's image from images/console, as named by deploy/base/console.
# dev-up builds it and loads it into kind, where it is served on the host at
# http://localhost:$CONSOLE_PORT (deploy/kind/cluster.yaml).
CONSOLE_IMAGE=changeport/console:local
CONSOLE_PORT=8088

# cloud-provider-kind gives LoadBalancer Services on kind an address: a
# container per Service on the kind Docker network. It runs as a container on
# the host's Docker, watching the kind clusters.
CLOUD_PROVIDER_KIND_IMAGE=registry.k8s.io/cloud-provider-kind/cloud-controller-manager:v0.12.0@sha256:1b97632e5dfec8f83c7e970cf18cedb9e6b707e272011d712cabf6ab59d323c9
CLOUD_PROVIDER_KIND_CONTAINER=changeport-cloud-provider-kind

# The host gateway (cmd/hostgateway) lets Kafka clients on this machine reach
# the customers' clusters: it runs on the kind network with Kafka's port and
# its DNS published on the loopback address. HOST_DNS_PORT is what
# just host-dns points the host's resolver at for changeport.test.
HOST_GATEWAY_CONTAINER=changeport-host-gateway
HOST_KAFKA_PORT=9094
HOST_DNS_PORT=15353

# Every other image the platform components and customer clusters run on kind,
# matching the versions in deploy/upstream-files.txt and
# internal/provisioning.KafkaVersion. They are pulled once into the host's
# Docker, which keeps them across cluster rebuilds, and loaded into every kind
# node; pulling 400 MB Kafka images on each node can outlast Strimzi's
# timeouts. just e2e fails if a pod runs an image missing here.
KIND_PRELOAD_IMAGES=(
  quay.io/strimzi/operator:1.3.0
  quay.io/strimzi/drain-cleaner:1.8.0
  chrislusf/seaweedfs:4.48
  victoriametrics/victoria-metrics:v1.154.1
  quay.io/jetstack/cert-manager-cainjector:v1.21.2
  quay.io/jetstack/cert-manager-controller:v1.21.2
  quay.io/jetstack/cert-manager-webhook:v1.21.2
  postgres:17.11
  quay.io/apicurio/apicurio-registry:3.3.3
)

# The Python image and Confluent's Python client that tests run clients with
# as customers would: the connection guide's example, and decoding a CDC
# source's Avro through the registry gateway.
# shellcheck disable=SC2034 # used by the tests that source this file
PYTHON_IMAGE=python:3.13-slim@sha256:d98cc29d3266e535dd9da1099688d9cb3ca4753813571e071763d17725460962
# shellcheck disable=SC2034
CONFLUENT_KAFKA_PYTHON=2.16.0
# The Maven image, and Confluent's Java serializer and Avro, that tests run
# Java clients with as customers would.
# shellcheck disable=SC2034
MAVEN_IMAGE=maven:3.9.11-eclipse-temurin-21@sha256:6fdc855a6ed81d288ca7ca37ac6ff5e9308b612485c0801d70b25a858c83d237
# shellcheck disable=SC2034
CONFLUENT_SERIALIZER=8.3.3
# shellcheck disable=SC2034
AVRO=1.12.1
# The images and client versions the docs' examples run with, besides
# Python's and Maven's.
# shellcheck disable=SC2034
JAVA_IMAGE=eclipse-temurin:21-jdk@sha256:23cc5734ff46e776f51ce66eb9ee08444fd47caabec0a95b7eb6e94be2d3696d
# shellcheck disable=SC2034
GO_IMAGE=golang:1.26.5@sha256:705e964a93a2fd2e75c7d59bb7d781b57e30f12293ffde5175c69229e18fb678
# shellcheck disable=SC2034
NODE_IMAGE=node:24-slim@sha256:55fb5f5a527ea2c5c4a95f963e48ef90aa38c7b346054fdc8ee9957a2b55d205
# shellcheck disable=SC2034
FRANZ_GO=v1.22.2
# shellcheck disable=SC2034
CONFLUENT_KAFKA_JAVASCRIPT=1.11.0
# Those of the examples with Avro, the custom sources doc's and the reading
# sources doc's: franz-go's schema registry client and its author's Avro
# package, Confluent's JavaScript schema registry client, and the Avro
# package that decodes with it.
# shellcheck disable=SC2034
FRANZ_GO_SR=v1.9.0
# shellcheck disable=SC2034
TWMB_AVRO=v1.11.0
# shellcheck disable=SC2034
CONFLUENT_SCHEMAREGISTRY_JAVASCRIPT=1.11.0
# shellcheck disable=SC2034
AVSC=5.7.9
# Maven's plugin that resolves a Java client's classpath.
MAVEN_DEPENDENCY_PLUGIN=3.7.0
# Builds a Java client in the Maven image's current folder, writing its
# classpath to ./classpath: offline from what earlier runs downloaded
# (prepare_maven_client), or else online, up to three times, as Maven Central
# can be out of a runner's reach for longer than any retry lasts, which Maven
# reports as no plugin found. The offline build's errors are left out: the
# online build repeats those that are not about missing downloads.
# A script in the container runs it, spliced in as "$MAVEN_BUILD".
# shellcheck disable=SC2034,SC2016 # it expands in the container
MAVEN_BUILD='maven_build() {
    mvn -q -B "$@" org.apache.maven.plugins:maven-dependency-plugin:'"$MAVEN_DEPENDENCY_PLUGIN"':build-classpath -Dmdep.outputFile=classpath compile
  }
  maven_build -o >/dev/null 2>&1 || for attempt in 1 2 3; do
    maven_build && break
    [ "$attempt" = 3 ] && exit 1
    echo "Maven failed; trying again in $((attempt * 20))s" >&2
    sleep $((attempt * 20))
  done'

# What runs on the kind control-plane node, apart from customers' brokers on
# the workers (deploy/overlays/kind): the metrics and alerting pipeline, with
# its alert receiver, the timeline's store, Mailpit, which keeps the email the
# platform sends, and the provisioner, whose image is built locally.
# Images are loaded by tag: one saved by digest alone has no name to import
# under, and containerd then fails to create its containers.
KIND_CONTROL_PLANE_IMAGES=(
  victoriametrics/victoria-metrics:v1.154.1
  victoriametrics/victoria-logs:v1.53.0
  victoriametrics/vmalert:v1.154.1
  quay.io/prometheus/alertmanager:v0.34.2
  python:3.13.17-slim
  axllent/mailpit:v1.33.1
)

CLUSTER_NAME=${CLUSTER_NAME:-changeport}
KUBE_CONTEXT="kind-${CLUSTER_NAME}"
BIN_DIR="$ROOT/bin"
KUBECTL_BIN="$BIN_DIR/kubectl-$KUBECTL_VERSION"
BUN_BIN="$BIN_DIR/bun-$BUN_VERSION"
TERRAFORM_BIN="$BIN_DIR/terraform-$TERRAFORM_VERSION"

log() { printf '\033[1m==> %s\033[0m\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# Keeps a Mac from idle sleep until the calling script exits: a sleep pauses
# kind, and outlasts the timeouts of the tests that run on it, as a consumer
# group that waited 11 minutes to form did while the Mac slept. Every script
# that sources this file stays awake, a test run on its own too. Disowned,
# so that a script's bare wait does not wait for it, which waits for the
# script.
stay_awake() {
  if command -v caffeinate >/dev/null; then
    caffeinate -i -w $$ &
    disown
  fi
}
stay_awake

# Runs a command that downloads over the network up to three times, as
# registries and mirrors fail now and then: quay.io answering 503 for a
# layer, registry.k8s.io 429 when it rate limits the runner, or Ubuntu's
# package mirror not resolving.
retry_network() {
  local attempt
  for attempt in 1 2 3; do
    "$@" && return 0
    if [[ $attempt -lt 3 ]]; then
      log "It failed; trying again in $((attempt * 20))s"
      sleep $((attempt * 20))
    fi
  done
  return 1
}

# Pulls the images that are not here yet. docker run pulls a missing one
# itself, but only once, so that one bad answer of a registry fails a test.
# Usage: pull_images <image>...
pull_images() {
  local image
  for image in "$@"; do
    docker image inspect "$image" >/dev/null 2>&1 && continue
    log "Pulling $image"
    retry_network docker pull --quiet "$image" >/dev/null || return
  done
}

# kubectl always targets KUBE_CONTEXT, never the current context. It is the
# local kind cluster unless a script sets it explicitly (hack/platform-apply.sh).
kubectl() { "$KUBECTL_BIN" --context "$KUBE_CONTEXT" "$@"; }
kind() { "$BIN_DIR/kind" "$@"; }
# Runs the provisioning CLI against KUBE_CONTEXT.
provisioner() { go run ./cmd/provisioner "$1" -context "$KUBE_CONTEXT" "${@:2}"; }

# Prints the content-addressed name of a locally built image, such as
# changeport/agent:7a88857b2635 for changeport/agent:local: a rebuild with
# new content gets a new name, so the pods running it roll.
content_tag() {
  local id
  id=$(docker image inspect -f '{{.Id}}' "$1")
  id=${id#sha256:}
  echo "${1%:*}:${id:0:12}"
}

# Tags image with its content tag and removes the content tags of its earlier
# builds, so that rebuilds do not fill Docker's disk. Usage: tag_content <image>
tag_content() {
  local image=$1 current old
  current=$(content_tag "$image")
  docker tag "$image" "$current"
  while read -r old; do
    [[ $old == "$current" || $old == "$image" ]] || docker rmi "$old" >/dev/null 2>&1 || true
  done < <(docker images --format '{{.Repository}}:{{.Tag}}' "${image%:*}")
}

# Prints count random characters of a tr set, such as a-z0-9. It reads a
# fixed amount of randomness, so that no pipe closes early under pipefail.
# Usage: random_string <set> <count>
random_string() {
  local chars
  chars=$(head -c 2048 /dev/urandom | LC_ALL=C tr -dc "$1")
  [[ ${#chars} -ge $2 ]] || die "too few random characters of $1"
  echo "${chars:0:$2}"
}

sha256_of() {
  if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

require_tools() {
  command -v go >/dev/null || die "Go is required: https://go.dev/dl/"
  command -v docker >/dev/null || die "Docker is required: https://docs.docker.com/get-docker/"
  docker info >/dev/null 2>&1 || die "Docker is not running"
}

# Builds kind at the version pinned in tools/go.mod.
ensure_kind() { go -C "$ROOT/tools" build -o "$BIN_DIR/" sigs.k8s.io/kind; }

# Downloads envtest's kube-apiserver and etcd into bin/envtest, unless they
# are there, and prints their directory for KUBEBUILDER_ASSETS.
envtest_assets() {
  go -C "$ROOT/tools" build -o "$BIN_DIR/" sigs.k8s.io/controller-runtime/tools/setup-envtest
  "$BIN_DIR/setup-envtest" use "$ENVTEST_K8S_VERSION" --bin-dir "$BIN_DIR/envtest" -p path
}

# Stops the envtest API servers and etcds that a go test killed midway, by a
# timeout or ctrl-C, left running: orphans, whose parent is init. Each pair
# keeps a little CPU and a few hundred MB until stopped, and they add up.
stop_orphaned_envtest() {
  local pids
  pids=$(ps -Ao pid=,ppid=,command= | awk -v dir="$BIN_DIR/envtest/" '$2 == 1 && index($3, dir) == 1 {print $1}')
  [[ -n $pids ]] || return 0
  log "Stopping $(wc -w <<<"$pids" | tr -d ' ') envtest processes that killed tests left running"
  # shellcheck disable=SC2086 # one PID per word
  kill $pids 2>/dev/null || true
  # An API server can take minutes to shut down; nothing needs what they
  # hold, so those still running after 10 seconds are killed.
  local pid _
  for _ in $(seq 10); do
    sleep 1
    for pid in $pids; do
      kill -0 "$pid" 2>/dev/null && continue 2
    done
    return 0
  done
  # shellcheck disable=SC2086
  kill -9 $pids 2>/dev/null || true
}

# Downloads url to dest unless dest already has the SHA-256 want. The file only
# appears at dest once its checksum matches. Failed and stalled downloads are
# retried for about two minutes, with growing pauses, as GitHub's release
# downloads answer 5xx now and then.
download_verified() {
  local url=$1 want=$2 dest=$3 tmp
  [[ -f "$dest" && $(sha256_of "$dest") == "$want" ]] && return
  log "Downloading $url"
  mkdir -p "$(dirname "$dest")"
  tmp=$(mktemp "$dest.XXXXXX")
  if ! curl -fsSL --retry 7 --retry-all-errors --connect-timeout 30 --speed-limit 1024 --speed-time 60 -o "$tmp" "$url"; then
    rm -f "$tmp"
    die "download of $url failed"
  fi
  if [[ $(sha256_of "$tmp") != "$want" ]]; then
    rm -f "$tmp"
    die "checksum mismatch for $url"
  fi
  mv "$tmp" "$dest"
}

ensure_kubectl() {
  local os arch want
  os=$(uname -s | tr '[:upper:]' '[:lower:]')
  arch=$(uname -m)
  case "$arch" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
  case "$os/$arch" in
    darwin/arm64) want=fd65982c97ddad3106754b69ffa196d0e543aa591930ae52aed1adfb92f8c77f ;;
    darwin/amd64) want=6851381c486ff6edd691623e3d65c87cb9a5b02887ff8fbbb38d8a031b748387 ;;
    linux/amd64) want=65691ff77eb6fa44c908b77a1082c9f092c3b9733b5cefabec0d1104890e21a8 ;;
    linux/arm64) want=ff749f4b78d9c4f1ec87307df9b50119ed819e2094aa9810cb9acffc3286c8c7 ;;
    *) die "unsupported platform $os/$arch" ;;
  esac
  download_verified "https://dl.k8s.io/release/$KUBECTL_VERSION/bin/$os/$arch/kubectl" "$want" "$KUBECTL_BIN"
  chmod +x "$KUBECTL_BIN"
}

# Downloads the pinned Bun into bin/, checksum-verified, unless it is there.
ensure_bun() {
  local pinned os arch want archive
  pinned=$(sed -n 's/^ *"packageManager": "bun@\(.*\)",*$/\1/p' web/package.json)
  [[ "$pinned" == "$BUN_VERSION" ]] ||
    die "web/package.json pins Bun ${pinned:-nowhere} but hack/lib.sh pins $BUN_VERSION; change both, with the checksums"
  [[ -x "$BUN_BIN" ]] && return
  os=$(uname -s | tr '[:upper:]' '[:lower:]')
  arch=$(uname -m)
  case "$arch" in x86_64) arch=x64 ;; arm64) arch=aarch64 ;; esac
  case "$os-$arch" in
    darwin-aarch64) want=80afd4c069b46a6fa8f3ec520bebc750a7843e4a8d5b9583d29ad436c00a3403 ;;
    darwin-x64) want=62660e6438eb872278877acca77e1152d5d031324df368d4a81b428211489d2d ;;
    linux-x64) want=3e730528d89775f03f87f05c06787c4df4099d0a37f3f252e7b829cb23816e18 ;;
    linux-aarch64) want=efa9813da5ed72423bf847f916e8d2c47c0d776add972354026a75e10da9aa21 ;;
    *) die "unsupported platform $os-$arch" ;;
  esac
  archive="$BIN_DIR/bun-$BUN_VERSION-$os-$arch.zip"
  download_verified "https://github.com/oven-sh/bun/releases/download/bun-v$BUN_VERSION/bun-$os-$arch.zip" "$want" "$archive"
  unzip -o -q -j "$archive" "bun-$os-$arch/bun" -d "$BIN_DIR/bun-unpack"
  mv "$BIN_DIR/bun-unpack/bun" "$BUN_BIN"
  rm -rf "$BIN_DIR/bun-unpack" "$archive"
  chmod +x "$BUN_BIN"
}

# Downloads the pinned Terraform into bin/, checksum-verified, unless it is
# there. Checksums: https://releases.hashicorp.com/terraform/$TERRAFORM_VERSION/
ensure_terraform() {
  local os arch want archive
  [[ -x "$TERRAFORM_BIN" ]] && return
  os=$(uname -s | tr '[:upper:]' '[:lower:]')
  arch=$(uname -m)
  case "$arch" in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; esac
  case "$os/$arch" in
    darwin/arm64) want=85e1bc78ab45bdc5f82a7bac3929e37d072834a584d22583a2498dc67bb624cd ;;
    darwin/amd64) want=794a36c3f7ebf6c58f2089c226068a539d1705ba358a5679b51671c8dc7ebc7b ;;
    linux/amd64) want=38034b38d03096399a7a1264a14561a8029b2b496fd1f169452656e53968f1b7 ;;
    linux/arm64) want=a750b5a11038f165846b2658c40c88cd7070aa67a61bab431a14ba27928ea9ea ;;
    *) die "unsupported platform $os/$arch" ;;
  esac
  archive="$BIN_DIR/terraform-$TERRAFORM_VERSION-${os}_$arch.zip"
  download_verified "https://releases.hashicorp.com/terraform/$TERRAFORM_VERSION/terraform_${TERRAFORM_VERSION}_${os}_$arch.zip" "$want" "$archive"
  unzip -o -q "$archive" terraform -d "$BIN_DIR/terraform-unpack"
  mv "$BIN_DIR/terraform-unpack/terraform" "$TERRAFORM_BIN"
  rm -rf "$BIN_DIR/terraform-unpack" "$archive"
  chmod +x "$TERRAFORM_BIN"
}
# Every module and environment shares one copy of each provider, which the
# lock files' checksums still verify.
terraform() {
  ensure_terraform
  mkdir -p "$BIN_DIR/terraform-plugins"
  TF_PLUGIN_CACHE_DIR="$BIN_DIR/terraform-plugins" "$TERRAFORM_BIN" "$@"
}

# Keeps what a Postgres source and its Connect worker said, in
# diagnostics/<source>, which CI uploads with what hack/diagnostics.sh
# collects: a failed CDC test calls it before its clean-up deletes the
# source, and with it the worker and its logs.
keep_source_diagnostics() {
  local namespace=$1 source=$2 out="$ROOT/diagnostics/$2"
  mkdir -p "$out"
  kubectl -n "$namespace" get postgressource "$source" -o yaml >"$out/source.yaml" 2>&1 || true
  kubectl -n "$namespace" get kafkaconnect,kafkaconnector -o yaml >"$out/connect.yaml" 2>&1 || true
  kubectl -n "$namespace" logs -l strimzi.io/kind=KafkaConnect --tail=-1 --prefix >"$out/connect.log" 2>&1 || true
  log "Kept source $source and its Connect worker's logs in diagnostics/$source"
}

# Deletes the registry's subjects of a Postgres source's topics, which the
# registry keeps after the source goes. Only the Connect worker reaches the
# registry, and deleting a customer's last source removes both, so this
# comes first; the source is paused, or its heartbeats would register their
# subjects again. A topic's subjects refer to its row records' and go first.
# Usage: delete_source_subjects <namespace> <source>
delete_source_subjects() {
  local namespace=$1 source=$2 deleting reason="" listed subjects subject left
  # A source already gone, or going, may take the registry with it; a test
  # that deletes its source deletes its subjects before.
  deleting=$(kubectl -n "$namespace" get postgressource "$source" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null) || return 0
  [[ -z $deleting ]] || return 0
  # The phase says Stopped as soon as the source is asked to stop, the
  # reason only once its connector has. One that never stops, such as a
  # broken one, must not stop a cleanup.
  kubectl -n "$namespace" patch postgressource "$source" --type merge -p '{"spec":{"state":"Stopped"}}' >/dev/null 2>&1 || true
  for _ in $(seq 90); do
    reason=$(kubectl -n "$namespace" get postgressource "$source" -o jsonpath='{.status.conditions[?(@.type=="Ready")].reason}' 2>/dev/null) || true
    [[ $reason == Stopped ]] && break
    sleep 2
  done
  [[ $reason == Stopped ]] || log "Source $source did not stop: its connector may register its subjects again"
  registry_of() {
    kubectl -n "$namespace" exec changeport-connect-connect-0 -- curl -sf "http://changeport-registry:8080/apis/ccompat/v7$1" "${@:2}" 2>/dev/null
  }
  if ! listed=$(registry_of /subjects); then
    log "The registry did not answer: source $source's subjects stay in it"
    return 0
  fi
  subjects=$(jq -r '.[]' <<<"$listed" 2>/dev/null | grep -E "(^|[.])(${source}|${source//-/_})[.-]") || return 0
  for subject in $(grep -E -- '-(key|value)$' <<<"$subjects") $(grep -v -E -- '-(key|value)$' <<<"$subjects"); do
    registry_of "/subjects/$subject" -X DELETE >/dev/null || true
    registry_of "/subjects/$subject?permanent=true" -X DELETE >/dev/null || true
  done
  left=$(registry_of /subjects | jq -r '.[]' 2>/dev/null | grep -E "(^|[.])(${source}|${source//-/_})[.-]") || return 0
  log "The registry keeps source $source's subjects:"$'\n'"$left"
}

# Downloads every upstream file pinned in deploy/upstream-files.txt.
fetch_upstream_files() {
  local sha path url
  while read -r sha path url; do
    [[ -z "$sha" || "$sha" == \#* ]] && continue
    download_verified "$url" "$sha" "$ROOT/$path"
  done <"$ROOT/deploy/upstream-files.txt"
}

# Fails when Docker's disk is nearly full, and warns when it is getting there:
# kind, its images and the local object store all live on it, and a full disk
# shows up as obscure failures deep inside a test.
check_docker_disk() {
  local free_kb
  free_kb=$(docker run --rm --entrypoint df "$KAFKA_IMAGE" -Pk / | awk 'NR == 2 { print $4 }')
  if [[ $free_kb -lt $((2 * 1024 * 1024)) ]]; then
    die "Docker's disk has only $((free_kb / 1024)) MiB free; free space (docker system df) or enlarge the disk in Docker Desktop"
  elif [[ $free_kb -lt $((5 * 1024 * 1024)) ]]; then
    log "Warning: Docker's disk has only $((free_kb / 1024)) MiB free"
  fi
}

# Warns when Docker Desktop may take every processor of the Mac it runs on:
# a burst in its VM, such as Kafka clusters starting or images building,
# then competes with macOS itself, and the machine lags. On Linux Docker
# runs on the host, without a VM to cap.
check_docker_cpus() {
  [[ $(uname -s) == Darwin ]] || return 0
  local docker host
  docker=$(docker info --format '{{.NCPU}}')
  host=$(sysctl -n hw.ncpu)
  if ((docker >= host)); then
    log "Warning: Docker Desktop may use all $host processors of this Mac, so that a busy cluster lags it; leave macOS a few (Settings, Resources, CPU limit: about $((host * 2 / 3)))"
  fi
}

# Prints the build cache arguments of an image's build: with BUILD_CACHE=gha,
# as CI sets it, the layers come from and go to GitHub Actions' cache under
# the image's own scope; otherwise Docker's local cache is all there is.
# Usage: build_cache_args <scope>
build_cache_args() {
  [[ ${BUILD_CACHE:-} == gha ]] || return 0
  echo "--cache-from type=gha,scope=$1 --cache-to type=gha,mode=max,scope=$1"
}

build_kafka_image() {
  log "Building $KAFKA_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args kafka) -t "$KAFKA_IMAGE" images/kafka >/dev/null || return
  tag_content "$KAFKA_IMAGE"
}

build_connect_image() {
  log "Building $CONNECT_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args connect) -t "$CONNECT_IMAGE" images/connect >/dev/null || return
  tag_content "$CONNECT_IMAGE"
}

build_agent_image() {
  log "Building $AGENT_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args agent) -t "$AGENT_IMAGE" -f images/agent/Dockerfile . >/dev/null || return
  tag_content "$AGENT_IMAGE"
}

build_registry_gateway_image() {
  log "Building $REGISTRY_GATEWAY_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args registry-gateway) -t "$REGISTRY_GATEWAY_IMAGE" -f images/registry-gateway/Dockerfile . >/dev/null || return
  tag_content "$REGISTRY_GATEWAY_IMAGE"
}

build_sink_image() {
  log "Building $SINK_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args sink) -t "$SINK_IMAGE" -f images/sink/Dockerfile . >/dev/null || return
  tag_content "$SINK_IMAGE"
}

build_provisioner_image() {
  log "Building $PROVISIONER_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args provisioner) -t "$PROVISIONER_IMAGE" -f images/provisioner/Dockerfile . >/dev/null || return
  tag_content "$PROVISIONER_IMAGE"
}

build_console_image() {
  log "Building $CONSOLE_IMAGE"
  # shellcheck disable=SC2046 # the cache arguments are separate words
  retry_network docker buildx build --load --quiet $(build_cache_args console) -t "$CONSOLE_IMAGE" -f images/console/Dockerfile . >/dev/null || return
  tag_content "$CONSOLE_IMAGE"
}

# The git-ignored overlay kind_local_overlay writes.
KIND_LOCAL_OVERLAY="$ROOT/deploy/overlays/kind-local"

# Writes KIND_LOCAL_OVERLAY: the kind overlay with the locally built images.
# The provisioner and the console run the content tags of their images, and
# the provisioner gives customers those of the Kafka, agent, Connect,
# registry gateway and sink images, so that every pod rolls when its image is rebuilt.
kind_local_overlay() {
  local image kafka agent connect gateway sink provisioner console
  for image in "$KAFKA_IMAGE" "$AGENT_IMAGE" "$CONNECT_IMAGE" "$REGISTRY_GATEWAY_IMAGE" "$SINK_IMAGE" "$PROVISIONER_IMAGE" "$CONSOLE_IMAGE"; do
    docker image inspect "$image" >/dev/null 2>&1 || die "$image has not been built; run just dev-up"
  done
  kafka=$(content_tag "$KAFKA_IMAGE")
  agent=$(content_tag "$AGENT_IMAGE")
  connect=$(content_tag "$CONNECT_IMAGE")
  gateway=$(content_tag "$REGISTRY_GATEWAY_IMAGE")
  sink=$(content_tag "$SINK_IMAGE")
  provisioner=$(content_tag "$PROVISIONER_IMAGE")
  console=$(content_tag "$CONSOLE_IMAGE")
  mkdir -p "$KIND_LOCAL_OVERLAY"
  cat >"$KIND_LOCAL_OVERLAY/kustomization.yaml" <<KUSTOMIZATION
# Written by hack/lib.sh (kind_local_overlay); do not edit.
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../kind
images:
  - name: ${PROVISIONER_IMAGE%:*}
    newTag: "${provisioner##*:}"
  - name: ${CONSOLE_IMAGE%:*}
    newTag: "${console##*:}"
patches:
  - target:
      kind: Deployment
      name: changeport-provisioner
    patch: |-
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: -kafka-image=$kafka
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: -agent-image=$agent
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: -connect-image=$connect
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: -registry-gateway-image=$gateway
      - op: add
        path: /spec/template/spec/containers/0/args/-
        value: -sink-image=$sink
KUSTOMIZATION
}

cluster_exists() { kind get clusters 2>/dev/null | grep -x "$CLUSTER_NAME" >/dev/null; }

# Creates the kind cluster from deploy/kind/cluster.yaml, or checks that the
# existing one still matches it: three zone-labelled workers on the pinned
# Kubernetes version. Then preloads KIND_PRELOAD_IMAGES into its workers,
# KIND_CONTROL_PLANE_IMAGES and PROVISIONER_IMAGE into its control plane, and
# the content tags of KAFKA_IMAGE, AGENT_IMAGE, CONNECT_IMAGE,
# REGISTRY_GATEWAY_IMAGE, SINK_IMAGE, PROVISIONER_IMAGE and CONSOLE_IMAGE once they have
# been built.
ensure_kind_cluster() {
  if cluster_exists; then
    check_kind_cluster
  else
    log "Creating kind cluster $CLUSTER_NAME"
    kind create cluster --name "$CLUSTER_NAME" --config deploy/kind/cluster.yaml --image "$KIND_NODE_IMAGE" --wait 3m
  fi
  pull_images "${KIND_PRELOAD_IMAGES[@]}" "${KIND_CONTROL_PLANE_IMAGES[@]}"
  # The workers run these pods, and the control plane, which is tainted, the
  # few that tolerate it; every node keeps its own copy of each image.
  local workers control_plane
  workers=$(kind get nodes --name "$CLUSTER_NAME" | grep -v control-plane | paste -sd , -)
  control_plane=$(kind get nodes --name "$CLUSTER_NAME" | grep control-plane)
  log "Loading images into the kind nodes"
  kind_load "$workers" "${KIND_PRELOAD_IMAGES[@]}"
  kind_load "$control_plane" "${KIND_CONTROL_PLANE_IMAGES[@]}"
  local image
  for image in "$KAFKA_IMAGE" "$AGENT_IMAGE" "$CONNECT_IMAGE" "$REGISTRY_GATEWAY_IMAGE" "$SINK_IMAGE" "$PROVISIONER_IMAGE" "$CONSOLE_IMAGE"; do
    if docker image inspect "$image" >/dev/null 2>&1; then
      # A build interrupted before it tagged its image leaves it untagged.
      tag_content "$image"
      kind_load "$workers" "$(content_tag "$image")"
      prune_node_images "$image" "$workers"
    fi
  done
  if docker image inspect "$PROVISIONER_IMAGE" >/dev/null 2>&1; then
    kind_load "$control_plane" "$(content_tag "$PROVISIONER_IMAGE")"
    prune_node_images "$PROVISIONER_IMAGE" "$control_plane"
  fi
}

# Loads images from the host's Docker into the kind workers that lack them,
# quietly unless it fails. With Docker's containerd image store (Docker 29 on
# Linux), a pulled multi-platform image keeps only this platform's layers but
# kind load docker-image exports its whole index, which the workers' import
# rejects with "content digest ... not found" (kubernetes-sigs/kind#3795). So
# the images are saved for the workers' platform only and loaded as an
# archive, which kind imports on every node it is given; images every worker
# already has are left out.
# Usage: kind_load <comma-separated workers> <image>...
kind_load() {
  local workers=$1 image node archive output platform to_load=()
  for image in "${@:2}"; do
    for node in ${workers//,/ }; do
      if ! docker exec "$node" crictl inspecti -q "$image" >/dev/null 2>&1; then
        to_load+=("$image")
        break
      fi
    done
  done
  [[ ${#to_load[@]} -gt 0 ]] || return 0
  platform=linux/$(docker version -f '{{.Server.Arch}}')
  archive=$(mktemp "${TMPDIR:-/tmp}/kind-images.XXXXXX")
  if ! output=$({ docker image save --platform "$platform" -o "$archive" "${to_load[@]}" &&
    kind load image-archive --name "$CLUSTER_NAME" --nodes "$workers" "$archive"; } 2>&1); then
    rm -f "$archive"
    die "could not load images into the kind workers:"$'\n'"$output"
  fi
  rm -f "$archive"
  # Importing an archive also names each image import-<date>@<digest>,
  # beside its tag. Those names would keep every earlier build's layers
  # after prune_node_images untags them, and fill Docker's disk within a
  # day of rebuilds; the tags keep what is in use.
  for node in ${workers//,/ }; do
    docker exec "$node" sh -c "ctr -n k8s.io images ls -q | grep '^import-' | xargs -r ctr -n k8s.io images rm --sync" >/dev/null 2>&1 || true
  done
}

# Removes the content tags of image's earlier builds from the kind workers,
# where kind load leaves them, unless a container still runs them.
# Usage: prune_node_images <image> <comma-separated workers>
prune_node_images() {
  local image=$1 workers=$2 current node old
  current=docker.io/$(content_tag "$image")
  for node in ${workers//,/ }; do
    while read -r old; do
      [[ $old == "$current" || $old == "docker.io/$image" ]] && continue
      docker exec "$node" crictl rmi "$old" >/dev/null 2>&1 || true
    done < <(docker exec "$node" crictl images | awk -v repo="docker.io/${image%:*}" '$1 == repo { print $1 ":" $2 }')
  done
}

# Starts cloud-provider-kind unless it is already running. The Gateway API
# controller it also offers is not used.
ensure_cloud_provider_kind() {
  [[ $(docker inspect -f '{{.State.Running}}' "$CLOUD_PROVIDER_KIND_CONTAINER" 2>/dev/null) == true ]] && return
  docker rm -f "$CLOUD_PROVIDER_KIND_CONTAINER" >/dev/null 2>&1 || true
  pull_images "$CLOUD_PROVIDER_KIND_IMAGE"
  log "Starting cloud-provider-kind"
  docker run -d --name "$CLOUD_PROVIDER_KIND_CONTAINER" --restart unless-stopped --network kind \
    -v /var/run/docker.sock:/var/run/docker.sock "$CLOUD_PROVIDER_KIND_IMAGE" --gateway-channel disabled >/dev/null
}

# Starts the host gateway from the provisioner image, anew, so that it runs
# the latest build with the current cluster's credentials. It reads the load
# balancers' Services as the kind cluster's admin, on the kind network.
ensure_host_gateway() {
  local kubeconfig="$BIN_DIR/host-gateway.kubeconfig"
  kind get kubeconfig --internal --name "$CLUSTER_NAME" >"$kubeconfig"
  chmod 600 "$kubeconfig"
  docker rm -f "$HOST_GATEWAY_CONTAINER" >/dev/null 2>&1 || true
  log "Starting the host gateway on 127.0.0.1:$HOST_KAFKA_PORT"
  docker run -d --name "$HOST_GATEWAY_CONTAINER" --restart unless-stopped --network kind \
    --user "$(id -u):$(id -g)" -v "$kubeconfig:/kubeconfig:ro" -e KUBECONFIG=/kubeconfig \
    -p "127.0.0.1:$HOST_KAFKA_PORT:9094" -p "127.0.0.1:$HOST_DNS_PORT:15353/udp" \
    --entrypoint /hostgateway "$(content_tag "$PROVISIONER_IMAGE")" >/dev/null ||
    die "could not start the host gateway; is port $HOST_KAFKA_PORT of 127.0.0.1 taken, by a local Kafka perhaps?"
}

# Prints "<public name> <address>" for each load balancer of a customer's
# public listener, from the external-dns hostname annotations that publish the
# names on EKS.
public_addresses() {
  kubectl -n "customer-$1" get services -l "strimzi.io/cluster=$1" -o jsonpath='{range .items[?(@.spec.type=="LoadBalancer")]}{.metadata.annotations.external-dns\.alpha\.kubernetes\.io/hostname}{" "}{.status.loadBalancer.ingress[0].ip}{"\n"}{end}'
}

# Prints the first code block of the given language after a heading of a
# customer doc, such as site/content/docs/connecting.md: the first such
# heading, or the first after that of the section, when several have it.
# Usage: doc_example <file> <heading> <language> [section]
doc_example() {
  awk -v heading="$2" -v fence="\`\`\`$3" -v section="${4:-}" '
    section != "" { if ($0 == section) section = ""; next }
    $0 == heading { found = 1; next }
    found && $0 == fence { inside = 1; next }
    inside && $0 == "```" { exit }
    inside { print }
  ' "$1"
}

# Prepares a Kafka client container for a customer's public listener on kind,
# as a client outside the cluster would connect: it writes the admin user's
# client.properties into dir (mounted at /config) and sets KAFKA_CLIENT, the
# docker run arguments that resolve the public names to the load balancers.
# Usage: prepare_kafka_client <customer> <dir>
prepare_kafka_client() {
  provisioner credentials -customer "$1" >"$2/client.properties"
  kafka_client_container "$1" "$2"
}

# Sets KAFKA_CLIENT, the docker run arguments of a Kafka client container
# that mounts dir at /config and resolves the customer's public names to
# their load balancers. The tools run a few seconds each, many at once in the
# tests, so their JVMs compile less and use one processor's worth of threads
# rather than the whole Docker VM's: half the CPU time of Kafka's defaults,
# and no slower. They share the Docker host's network, which reaches the load
# balancers on the kind network as clients outside it would: a container on
# a network of its own adds an interface to the host as it starts, which
# Chrome takes for a change of network, failing the requests of the console
# end-to-end tests' pages meanwhile with ERR_NETWORK_CHANGED.
# Usage: kafka_client_container <customer> <dir>
kafka_client_container() {
  local customer=$1 dir=$2 name address hosts=0
  KAFKA_CLIENT=(--rm --network host -e LOG_DIR=/tmp/kafka-logs -v "$dir:/config:ro"
    -e "KAFKA_JVM_PERFORMANCE_OPTS=-XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:ActiveProcessorCount=1")
  while read -r name address; do
    [[ -n "$name" && -n "$address" ]] || die "a load balancer of customer $customer has no public name or address yet"
    KAFKA_CLIENT+=(--add-host "$name:$address")
    hosts=$((hosts + 1))
  done < <(public_addresses "$customer")
  [[ $hosts -gt 0 ]] || die "customer $customer has no load balancers"
}

# Writes the local CA, from the truststore lines of client.properties in
# dir, to dir/ca.crt.
# Usage: write_local_ca <dir>
write_local_ca() {
  sed -n '/BEGIN CERTIFICATE/,/END CERTIFICATE/p' "$1/client.properties" |
    sed -E 's/^ssl\.truststore\.certificates=//; s/^ +//; s/ \\$//' >"$1/ca.crt"
  grep -q "BEGIN CERTIFICATE" "$1/ca.crt" || die "$1/client.properties holds no CA certificate"
}

# What a client container runs to trust the local CA of write_local_ca
# besides the public ones, as the system does, so that the docs' examples run
# in it unchanged.
# shellcheck disable=SC2034 # the docs' tests use it
TRUST_LOCAL_CA='mkdir -p /etc/ssl/certs && cat /config/ca.crt >>/etc/ssl/certs/ca-certificates.crt && export SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt'

# Prepares a client of a customer's schema registry gateway on kind, as a
# client outside the cluster reaches it, once its load balancer passes
# connections on: it writes the local CA to dir/ca.crt, and sets
# REGISTRY_HOST, the gateway's public name, and REGISTRY_CLIENT, the docker
# run arguments that resolve it. A new load balancer takes a moment to pass
# connections on; until then they may hang. The gateway answers 401 without
# credentials once it does.
# Usage: prepare_registry_client <customer> <dir> (after prepare_kafka_client)
prepare_registry_client() {
  local customer=$1 dir=$2 address="" status=""
  REGISTRY_HOST="registry.$customer.kafka.changeport.test"
  for _ in $(seq 60); do
    address=$(kubectl -n "customer-$customer" get service changeport-registry-gateway -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
    [[ -n $address ]] && break
    sleep 2
  done
  [[ -n $address ]] || die "the registry gateway's load balancer has no address"
  REGISTRY_CLIENT=(--add-host "$REGISTRY_HOST:$address")
  write_local_ca "$dir"
  for _ in $(seq 30); do
    status=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" \
      -s -m 5 --cacert /config/ca.crt -o /dev/null -w '%{http_code}' "https://$REGISTRY_HOST/subjects" 2>/dev/null || true)
    [[ $status == 401 ]] && return
    sleep 4
  done
  die "the registry gateway at $address does not answer: $status"
}

# Sets MAVEN_CLIENT, the docker run arguments that keep what MAVEN_BUILD
# downloads in ~/.cache/changeport/maven, which CI caches (ci.yml).
# Usage: prepare_maven_client
prepare_maven_client() {
  local repository="$HOME/.cache/changeport/maven"
  mkdir -p "$repository"
  # shellcheck disable=SC2034 # the tests with Java clients use it
  MAVEN_CLIENT=(-v "$repository:/root/.m2/repository")
}

# Waits until a customer's registry gateway has rolled and its old pods,
# which serve for a while once asked to stop, are gone.
# Usage: wait_registry_gateway_rolled <customer>
wait_registry_gateway_rolled() {
  local stopping
  kubectl -n "customer-$1" rollout status deploy/changeport-registry-gateway --timeout=5m >/dev/null
  for _ in $(seq 60); do
    stopping=$(kubectl -n "customer-$1" get pods -l app.kubernetes.io/name=changeport-registry-gateway -o jsonpath='{.items[*].metadata.deletionTimestamp}')
    [[ -z $stopping ]] && return
    sleep 1
  done
  die "the registry gateway's old pods are still there a minute after it rolled"
}

# Waits until a user signs in to the registry gateway of
# prepare_registry_client, for up to three minutes: the gateway's pods may
# start before Strimzi writes a new user's Secret, which the kubelet then
# mounts within its sync period. Each pod learns of the user on its own, so
# ten connections in a row have to sign in.
# Usage: wait_registry_sign_in <user> <password>
wait_registry_sign_in() {
  local status="" requests=()
  for _ in $(seq 10); do requests+=(-o /dev/null "https://$REGISTRY_HOST/subjects"); done
  for _ in $(seq 36); do
    status=$(docker run "${KAFKA_CLIENT[@]}" "${REGISTRY_CLIENT[@]}" --entrypoint curl "$KAFKA_IMAGE" -s -m 10 --cacert /config/ca.crt \
      --http1.1 -H 'Connection: close' -u "$1:$2" -w '%{http_code} ' "${requests[@]}" || true)
    [[ $status == "$(printf '200 %.0s' {1..10})" ]] && return
    sleep 5
  done
  die "user $1 cannot sign in to the registry gateway after 3 minutes: $status"
}

# Lists a directory of the local object store, such as
# /buckets/changeport-tiered-storage/customer-demo/, one entry per line.
# Usage: object_store_ls <path>
object_store_ls() { kubectl -n object-store exec deploy/seaweedfs -- sh -c "echo 'fs.ls $1' | weed shell 2>/dev/null"; }

# Prints the HTTP status the console at localhost answers GET /api/config
# with (200 configured, 503 not), once it answers at all: right after a
# restart, the old pod may drop connections for a moment.
# Usage: console_config_status
console_config_status() {
  local code
  for _ in $(seq 30); do
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://localhost:$CONSOLE_PORT/api/config" || true)
    if [[ $code != 000 ]]; then
      echo "$code"
      return
    fi
    sleep 2
  done
  die "the console at http://localhost:$CONSOLE_PORT does not answer"
}

# Prints the value of a PromQL query against the metrics store that returns at
# most one number, or nothing when it returns no series. It goes through the
# Kubernetes API server's service proxy, so it needs no port-forward.
metrics_query() {
  local encoded
  encoded=$(printf '%s' "$1" | od -An -tx1 -v | tr -d ' \n' | sed 's/../%&/g')
  kubectl get --raw "/api/v1/namespaces/metrics/services/victoria-metrics:http/proxy/api/v1/query?query=$encoded" |
    sed -nE 's/.*"value":\[[^,]*,"([^"]*)"\].*/\1/p'
}

# Creates a Postgres CDC source of the stand-in database on kind
# (deploy/base/source-postgres) as the console does, as its service account,
# as internal/console's KubeSources does: the source first, which waits for
# its password, then the write-once password Secret, which the source owns.
# Tables are comma-separated, such as public.customers,public.orders.
# Usage: create_source_as_console namespace source id password tables retention-ms
create_source_as_console() {
  local namespace=$1 source=$2 id=$3 password=$4 tables=$5 retention=$6
  local console="system:serviceaccount:changeport:changeport-console" ca table yaml_tables="" uid
  ca=$(kubectl -n source-postgres get secret postgres-tls -o jsonpath='{.data.ca\.crt}' | base64 -d | sed 's/^/        /')
  for table in ${tables//,/ }; do
    yaml_tables+="    - {schema: ${table%%.*}, name: ${table#*.}}"$'\n'
  done
  kubectl create --as "$console" -f - >/dev/null <<SOURCE
apiVersion: changeport.io/v1alpha1
kind: PostgresSource
metadata:
  name: $source
  namespace: $namespace
spec:
  id: $id
  provider: generic
  connection:
    host: postgres.source-postgres.svc
    database: app
    passwordSecret: postgres-password-$source-1
    tls:
      mode: verify-full
      ca: |
$ca
  tables:
$yaml_tables  retentionMs: $retention
SOURCE
  uid=$(kubectl -n "$namespace" get postgressource "$source" -o jsonpath='{.metadata.uid}')
  kubectl create --as "$console" -f - >/dev/null <<SECRET
apiVersion: v1
kind: Secret
metadata:
  name: postgres-password-$source-1
  namespace: $namespace
  labels:
    changeport.io/source: $source
  ownerReferences:
    - {apiVersion: changeport.io/v1alpha1, kind: PostgresSource, name: $source, uid: $uid}
type: changeport.io/postgres-password
immutable: true
stringData:
  password: $password
SECRET
}

# Waits until a PostgresSource streams, for up to 10 minutes.
wait_source_streaming() {
  local namespace=$1 source=$2
  for _ in $(seq 150); do
    [[ $(kubectl -n "$namespace" get postgressource "$source" -o jsonpath='{.status.phase}' 2>/dev/null) == Streaming ]] && return
    sleep 4
  done
  die "source $source is not streaming after 10 minutes: $(kubectl -n "$namespace" get postgressource "$source" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}' 2>/dev/null)"
}

# Port-forwards to a Service of the metrics namespace, such as
# victoria-metrics, in the background, and sets FORWARD_PORT to the local port
# and FORWARD_PID to the process, which the caller kills.
# Usage: port_forward <service> <port>
port_forward() {
  local service=$1 port=$2 output
  output=$(mktemp)
  # Not through the function kubectl: that runs in a subshell, and killing it
  # leaves kubectl running.
  "$KUBECTL_BIN" --context "$KUBE_CONTEXT" -n metrics port-forward "svc/$service" ":$port" >"$output" 2>&1 &
  FORWARD_PID=$!
  FORWARD_PORT=""
  for _ in $(seq 50); do
    FORWARD_PORT=$(sed -nE 's/^Forwarding from 127\.0\.0\.1:([0-9]+) .*/\1/p' "$output")
    [[ -n $FORWARD_PORT ]] && break
    sleep 0.2
  done
  if [[ -z $FORWARD_PORT ]]; then
    kill "$FORWARD_PID" 2>/dev/null || true
    die "could not port-forward to $service:"$'\n'"$(cat "$output")"
  fi
  rm -f "$output"
}

# Port-forwards to the local VictoriaMetrics in the background, and sets
# METRICS_PORT to the local port and METRICS_FORWARD to the process, which the
# caller kills.
metrics_port_forward() {
  port_forward victoria-metrics 8428
  METRICS_PORT=$FORWARD_PORT METRICS_FORWARD=$FORWARD_PID
}

# Runs the console's named metrics queries (internal/metrics) against the
# local VictoriaMetrics for tenant, through a port-forward. Each query must
# succeed, and those in expected (comma-separated names) must return series.
check_named_queries() {
  local tenant=$1 expected=$2 output
  output=$(mktemp)
  metrics_port_forward
  # Rates need two scrapes, 30 seconds apart, after the traffic they measure,
  # so a customer that just served its first messages may take a minute.
  local attempt
  for attempt in $(seq 10); do
    CHANGEPORT_METRICS_URL="http://127.0.0.1:$METRICS_PORT" CHANGEPORT_METRICS_TENANT="$tenant" \
      CHANGEPORT_METRICS_EXPECT="$expected" go test -count=1 -run TestQueriesAgainstVictoriaMetrics ./internal/metrics >"$output" 2>&1 && break
    if [[ $attempt -eq 10 ]]; then
      kill "$METRICS_FORWARD" 2>/dev/null || true
      die "the console's metrics queries failed for tenant $tenant:"$'\n'"$(cat "$output")"
    fi
    sleep 10
  done
  kill "$METRICS_FORWARD" 2>/dev/null || true
  rm -f "$output"
  log "The console's metrics queries work for tenant $tenant, with series for $expected"
}

# Evaluates the alerting rules of deploy/base/alerting/rules for a customer,
# one of its Postgres sources or one topic, against the local VictoriaMetrics, until
# exactly the alerts in firing (comma-separated names) have a series for it,
# ignoring how long they must hold; up to about 3 minutes by default, as the
# source controller reads a slot every minute and VictoriaMetrics scrapes
# every 30 seconds, or attempts times 10 seconds.
# Usage: check_alerts tenant source firing [attempts] [topic] (source empty for the customer or a topic)
check_alerts() {
  local tenant=$1 source=$2 firing=$3 attempts=${4:-18} topic=${5:-} output attempt
  local whose="${source:+source $source of }${topic:+topic $topic of }$tenant"
  output=$(mktemp)
  metrics_port_forward
  for attempt in $(seq "$attempts"); do
    CHANGEPORT_METRICS_URL="http://127.0.0.1:$METRICS_PORT" CHANGEPORT_ALERTS_TENANT="$tenant" CHANGEPORT_ALERTS_SOURCE="$source" \
      CHANGEPORT_ALERTS_TOPIC="$topic" CHANGEPORT_ALERTS_FIRING="$firing" go test -count=1 -run TestRulesAgainstVictoriaMetrics ./internal/alerts >"$output" 2>&1 && break
    if [[ $attempt -eq $attempts ]]; then
      kill "$METRICS_FORWARD" 2>/dev/null || true
      die "the alerts of $whose are not ${firing:-quiet}:"$'\n'"$(cat "$output")"
    fi
    sleep 10
  done
  kill "$METRICS_FORWARD" 2>/dev/null || true
  rm -f "$output"
  log "The alerts of $whose: ${firing:-none} firing"
}

# Fails unless the Snowflake test account's resource monitor caps its
# credits as its trial, or the end of it, allows (cmd/snowflakesql -step
# quota), before tests that use them, with the account's variables in the
# environment (README.md, Snowflake).
check_snowflake_quota() {
  local output
  if ! output=$(go -C "$ROOT" run ./cmd/snowflakesql -step quota 2>&1); then
    # go run adds a line with the exit status.
    output=${output%$'\n'exit status *}
    die "${output#error: }"
  fi
  log "$output"
}

# Prints a variable of the git-ignored .env at the repository root, without
# running .env as a script, or nothing.
dotenv_value() {
  [[ -f "$ROOT/.env" ]] || return 0
  sed -n "s/^$1=//p" "$ROOT/.env" | tail -1 | sed -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/"
}

check_kind_cluster() {
  log "kind cluster $CLUSTER_NAME already exists"
  local want=${KIND_NODE_IMAGE#kindest/node:} zones versions
  want=${want%@*}
  zones=$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.labels.topology\.kubernetes\.io/zone}{"\n"}{end}' | sort -u | grep -c . || true)
  versions=$(kubectl get nodes -o jsonpath='{range .items[*]}{.status.nodeInfo.kubeletVersion}{"\n"}{end}' | sort -u | paste -sd ' ' -)
  if [[ $zones -ne 3 || "$versions" != "$want" ]]; then
    die "kind cluster $CLUSTER_NAME has nodes in $zones zones on Kubernetes $versions; deploy/kind/cluster.yaml wants 3 zones on $want. Recreate it: just dev-down dev-up"
  fi
  if [[ $(docker port "$CLUSTER_NAME-control-plane" 30088/tcp 2>/dev/null) != "127.0.0.1:$CONSOLE_PORT" ]]; then
    die "kind cluster $CLUSTER_NAME does not publish the console on localhost:$CONSOLE_PORT, which deploy/kind/cluster.yaml asks for. Recreate it: just dev-down dev-up"
  fi
}
