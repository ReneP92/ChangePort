#!/usr/bin/env bash
# Checks which of CI's jobs hack/ci-changes.sh says a change needs, for a
# change of each kind.
# Usage: hack/ci-changes-test.sh
set -euo pipefail

changes="$(dirname "${BASH_SOURCE[0]}")/ci-changes.sh"
failed=0

# expect "FILES" JOB...: a change of FILES (one per line) needs exactly JOBs.
expect() {
  local files=$1 got want
  shift
  got=$(printf '%s\n' "$files" | "$changes" - 2>/dev/null | awk -F= '$2 == "true" { print $1 }' | sort | xargs)
  want=$(printf '%s\n' "$@" | sort | xargs)
  if [[ $got != "$want" ]]; then
    printf 'a change of %s needs [%s], not [%s]\n' "${files//$'\n'/, }" "$want" "$got" >&2
    failed=1
  fi
}

expect "site/index.html" site
expect "site/src/main.ts
site/tests/site.spec.ts" site
expect "site/content/docs/alerts.md" site go web e2e_core
expect "site/content/docs/custom-sources.md" site go web e2e_sources e2e_cdc
expect "site/content/docs/reading-sources.md" site go web e2e_cdc
expect "web/src/App.tsx" web go console e2e_core
expect "web/e2e/clerk/destinations.spec.ts" web go console e2e_core console_destinations
expect "hack/kafka-with.sh" e2e_core console
expect "hack/Transaction.java" e2e_core console
expect "hack/hanging-transaction-test.sh" e2e_cdc
expect "cmd/hangtxn/main.go" go e2e_cdc
expect "terraform/modules/static-site/main.tf" terraform
expect "hack/terraform.sh" terraform
expect "README.md" ""
expect "docs/PROJECT_PLAN.md" ""
expect "docs/runbook.md" go
expect "hack/alerting-tests/snowflake-row-counts.yaml" ""
expect "docs/metrics-labels.md" go
expect "images/kafka/Dockerfile" kafka_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console console_destinations
expect "images/connect/Dockerfile" connect_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations
expect "images/connect/registry-client/io/changeport/connect/TimedSchemaResolver.java" connect_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations
expect "hack/RegistryStallTest.java" connect_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations
expect "hack/UnwritableNumericsTest.java" connect_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations
expect "hack/ExplicitNullsTest.java" connect_image e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations
expect "internal/console/messages.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
# The console's destination test adds its source through the sources' API.
for file in source_handlers.go sources.go; do
  expect "internal/console/$file" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images console_destinations
done
expect "internal/console/source_handlers_test.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "deploy/base/alerting/rules/postgres-sources.yaml" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/cdc-test.sh" e2e_cdc
expect "internal/snowflake/merge_test.go" go snowflake e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/sink/engine.go" go snowflake e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/rowcount/source.go" go snowflake e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "go.sum" go snowflake e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "hack/go-test.sh" go snowflake e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "api/openapi.yaml" go web e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/bun.sh" site web go console e2e_core
expect "site/index.html
internal/agent/markers.go" site go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/chaos-test.sh" e2e_chaos
expect "hack/load.sh" e2e_failover e2e_chaos
expect "hack/alerting-test.sh" e2e_failover
expect "hack/usage-test.sh" e2e_core e2e_failover
expect "hack/cdc-recovery-test.sh" e2e_cdc
expect "hack/custom-source-test.sh" e2e_sources
expect "hack/custom-source-examples-test.sh" e2e_sources
expect "hack/reading-sources-test.sh" e2e_cdc
expect "hack/snowflake-sink-test.sh" e2e_destinations console_destinations
expect "hack/snowflake-exactly-once-test.sh" e2e_destinations console_destinations
expect "hack/snowflake-streaming-test.sh" e2e_destinations console_destinations
expect "hack/snowflake-row-count-test.sh" e2e_destinations console_destinations
expect "hack/snowflake-custom-sink-test.sh" e2e_destinations console_destinations
expect "hack/custom-writer.sh" console console_destinations
# What lands a source's tables in Snowflake runs the destinations suite,
# and the rest of the platform does not, as it uses the test account's
# credits.
expect "internal/controller/snowflakedestination.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/provisioning/templates/customer-cluster.yaml.tmpl" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "cmd/customwriter/main.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/controller/customsource.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/controller/registrygateways.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/registrygateway/gateway.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "cmd/sink/main.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "internal/controller/customer.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "api/v1alpha1/snowflakedestination_types.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations console images console_destinations
expect "api/v1alpha1/customer_types.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/e2e.sh" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/snowflake-lib.sh" e2e_destinations console_destinations
expect "hack/cdc-alerts-test.sh" e2e_alerts
expect "hack/cdc-schema-test.sh" e2e_alerts
expect "hack/custom-schema-test.sh" e2e_alerts
expect "hack/lag-test.sh" e2e_core
expect "hack/smoke-test.sh" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/ui-e2e.sh" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console images
expect "hack/ci-changes-test.sh" ""
# The infrastructure of CI runs every job but those using credits, which
# the weekly run covers (ci.yml).
expect "hack/ci-changes.sh" go terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_debezium console kafka_image connect_image images
expect ".github/workflows/ci.yml" go terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_debezium console kafka_image connect_image images
expect "justfile" go terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_debezium console kafka_image connect_image images
expect "hack/lib.sh" go terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_debezium console kafka_image connect_image images
expect "hack/debezium-upgrade-test.sh" e2e_debezium
expect "cmd/debeziumschemas/main.go" go e2e_debezium
expect "internal/cdc/schemachange/debezium.go" go e2e_debezium
expect "internal/cdc/schemachange/testdata/debezium/key.avsc" go e2e_debezium
expect "internal/cdc/schemachange/schemachange.go" go e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console images console_destinations

# Every script a suite of hack/e2e.sh runs marks that suite, so that a
# script one more suite comes to run is not left to the suites it ran in.
e2e="$(dirname "${BASH_SOURCE[0]}")/e2e.sh"
# scripts START END: the scripts hack/e2e.sh runs from the line matching
# START to the next matching END.
scripts() {
  awk -v start="$1" -v end="$2" '$0 ~ start { on = 1 } on { print } on && $0 ~ end { exit }' "$e2e" |
    { grep -o 'hack/[a-z-]*\.sh' || true; } | sort -u
}
for suite in core cdc sources failover destinations chaos alerts debezium; do
  if [[ $suite == core ]]; then
    ran=$(scripts '^core_suite' '^}')
  else
    ran=$(scripts "SUITE == $suite " '^fi')
  fi
  [[ -n $ran ]] || {
    echo "found no scripts of the $suite suite in hack/e2e.sh" >&2
    failed=1
  }
  for script in $ran; do
    marked=$(printf '%s\n' "$script" | "$changes" - 2>/dev/null)
    [[ $marked == *$'\n'"e2e_$suite=true"$'\n'* ]] || {
      printf 'a change of %s does not run the %s suite, which runs it (hack/e2e.sh)\n' "$script" "$suite" >&2
      failed=1
    }
  done
done

# The suites the end-to-end job's matrix runs.
suites() {
  local got
  got=$(printf '%s\n' "$1" | "$changes" - 2>/dev/null | sed -n 's/^e2e_suites=//p')
  [[ $got == "$2" ]] || {
    printf 'a change of %s runs the suites %s, not %s\n' "$1" "$2" "$got" >&2
    failed=1
  }
}
suites "hack/load.sh" '["failover","chaos"]'
suites "internal/agent/markers.go" '["core","cdc","sources","failover","chaos","alerts"]'
suites "site/index.html" '[]'
suites "images/connect/Dockerfile" '["core","cdc","sources","failover","chaos","alerts","destinations","debezium"]'
suites "internal/sink/engine.go" '["core","cdc","sources","failover","chaos","alerts","destinations"]'

every=$(printf '%s\n' go snowflake terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts e2e_destinations e2e_debezium console console_destinations kafka_image connect_image images | sort | xargs)
all=$("$changes" --all 2>/dev/null | awk -F= '$2 == "true" { print $1 }' | sort | xargs)
[[ $all == "$every" ]] || {
  printf -- '--all runs [%s], not every job [%s]\n' "$all" "$every" >&2
  failed=1
}
# A push runs every job but those using credits, which follow its files: a
# commit that only changes this test needs none of them, and one that
# changes the sink's code needs both. A base that is not known, as an older
# push's beyond the commits fetched, runs them too.
changes_path="$(cd "$(dirname "$changes")" && pwd)/ci-changes.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
git -C "$scratch" init -q
# Whoever runs this may sign their commits, with a key that is not at hand.
git -C "$scratch" config commit.gpgsign false
git -C "$scratch" -c user.name=ci -c user.email=ci@example.com commit -q --allow-empty -m base
base=$(git -C "$scratch" rev-parse HEAD)
pushed() {
  mkdir -p "$scratch/$(dirname "$1")"
  echo "$RANDOM" >>"$scratch/$1"
  git -C "$scratch" add -A
  git -C "$scratch" -c user.name=ci -c user.email=ci@example.com commit -q -m change
  (cd "$scratch" && "$changes_path" --all "$2" 2>/dev/null) | awk -F= '$2 == "true" { print $1 }' | sort | xargs
}
want=$(printf '%s\n' go terraform web site e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts console kafka_image connect_image images | sort | xargs)
got=$(pushed hack/ci-changes-test.sh "$base")
[[ $got == "$want" ]] || {
  printf -- '--all after a push of hack/ci-changes-test.sh runs [%s], not [%s]\n' "$got" "$want" >&2
  failed=1
}
base=$(git -C "$scratch" rev-parse HEAD)
got=$(pushed internal/sink/engine.go "$base")
want=$(tr ' ' '\n' <<<"$every" | grep -vx e2e_debezium | xargs)
[[ $got == "$want" ]] || {
  printf -- '--all after a push of internal/sink/engine.go runs [%s], not [%s]\n' "$got" "$want" >&2
  failed=1
}
base=$(git -C "$scratch" rev-parse HEAD)
got=$(pushed images/connect/Dockerfile "$base")
want=$(tr ' ' '\n' <<<"$every" | grep -vx snowflake | xargs)
[[ $got == "$want" ]] || {
  printf -- '--all after a push of images/connect/Dockerfile runs [%s], not [%s]\n' "$got" "$want" >&2
  failed=1
}
got=$(pushed site/index.html 0000000000000000000000000000000000000000)
[[ $got == "$every" ]] || {
  printf -- '--all after a push from an unknown commit runs [%s], not every job [%s]\n' "$got" "$every" >&2
  failed=1
}

# SNOWFLAKE_TESTS=off leaves out what uses credits, whatever changed, and
# nothing else.
without_credits=$(tr ' ' '\n' <<<"$every" | grep -vxE 'snowflake|e2e_destinations|console_destinations' | xargs)
off=$(SNOWFLAKE_TESTS=off "$changes" --all 2>/dev/null)
got=$(awk -F= '$2 == "true" { print $1 }' <<<"$off" | sort | xargs)
[[ $got == "$without_credits" ]] || {
  printf -- '--all with SNOWFLAKE_TESTS=off runs [%s], not [%s]\n' "$got" "$without_credits" >&2
  failed=1
}
[[ $off != *'"destinations"'* ]] || {
  echo "--all with SNOWFLAKE_TESTS=off runs the destinations suite" >&2
  failed=1
}
base=$(git -C "$scratch" rev-parse HEAD)
got=$(SNOWFLAKE_TESTS=off pushed internal/sink/engine.go "$base")
want=$(tr ' ' '\n' <<<"$without_credits" | grep -vx e2e_debezium | xargs)
[[ $got == "$want" ]] || {
  printf -- '--all after a push of internal/sink/engine.go with SNOWFLAKE_TESTS=off runs [%s], not [%s]\n' "$got" "$want" >&2
  failed=1
}
if SNOWFLAKE_TESTS=false "$changes" --all >/dev/null 2>&1; then
  echo "SNOWFLAKE_TESTS=false is taken for on or off" >&2
  failed=1
fi

[[ $failed == 0 ]] && echo "hack/ci-changes.sh marks the jobs each kind of change needs"
exit "$failed"
