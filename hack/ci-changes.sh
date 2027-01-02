#!/usr/bin/env bash
# Says which of CI's jobs a pull request needs (.github/workflows/ci.yml),
# from the files it changes, so that a change to the landing site does not
# wait for the end-to-end suites on kind. Each file marks the jobs whose
# results it can change; a file this does not know marks the platform's,
# which run nearly everything. Each end-to-end suite on kind counts as a job
# of its own: a change to one suite's scripts runs that suite alone. Pushes
# to main and runs started by hand run every job (--all), whatever changed,
# but the jobs that use the Snowflake test account's credits, of which it
# has 100 a month (README.md, Snowflake), and the debezium suite, which
# compares the Connect image with the one before: on a push, those run for
# the changes since the commit before it that need them, as on a pull
# request. SNOWFLAKE_TESTS=off leaves out those using credits whatever
# changed, as when the month's are used up (README.md, Snowflake).
#
# Usage: hack/ci-changes.sh [base]       the files changed since base
#                                        (default HEAD^1: the merge commit
#                                        GitHub checks out for a pull
#                                        request has the base branch as its
#                                        first parent)
#        hack/ci-changes.sh - <files     the files on stdin, one per line
#        hack/ci-changes.sh --all [base] every job, but those using credits
#                                        only for the files changed since
#                                        base, when given and known
#
# Prints job=true or job=false, one per line, then e2e_suites, the suites
# to run as a JSON list for the end-to-end job's matrix, which CI appends to
# $GITHUB_OUTPUT; and which file marked each job, on stderr.
set -euo pipefail

# The suites a change to the platform runs; the destinations suite runs for
# the changes that can change its results only, as it uses credits.
suites=(e2e_core e2e_cdc e2e_sources e2e_failover e2e_chaos e2e_alerts)
# snowflake is the Go job's tests against the Snowflake test account,
# e2e_destinations the suite that lands sources' tables in it, and
# console_destinations the console's tests that land one from its pages.
credits=(snowflake e2e_destinations console_destinations)
jobs=(go snowflake terraform web site "${suites[@]}" e2e_destinations e2e_debezium console console_destinations kafka_image connect_image images)
free=()
for job in "${jobs[@]}"; do
  [[ " ${credits[*]} " == *" $job "* ]] || free+=("$job")
done
# e2e_debezium checks the Connect image's schemas against those of the one
# at the base (hack/debezium-upgrade-test.sh), so a push runs it only for
# what can change its result, as a pull request does.
pushed=()
for job in "${free[@]}"; do
  [[ $job == e2e_debezium ]] || pushed+=("$job")
done
declare -A need why
for job in "${jobs[@]}"; do need[$job]=false; done

# mark FILE JOB...: FILE needs each JOB.
mark() {
  local file=$1 job
  shift
  for job in "$@"; do
    need[$job]=true
    why[$job]=${why[$job]:-$file}
  done
}

case ${SNOWFLAKE_TESTS:-on} in
on | off) ;;
*)
  echo "SNOWFLAKE_TESTS is on or off, not $SNOWFLAKE_TESTS" >&2
  exit 1
  ;;
esac

all_but_credits=false
case ${1:-} in
--all)
  if [[ -n ${2:-} ]] && git cat-file -e "$2^{commit}" 2>/dev/null; then
    files=$(git diff --name-only "$2" HEAD)
    all_but_credits=true
  else
    files=--all
  fi
  ;;
-) files=$(cat) ;;
*) files=$(git diff --name-only "${1:-HEAD^1}" HEAD) ;;
esac

while IFS= read -r file; do
  [[ -n $file ]] || continue
  case $file in
  --all) mark "$file" "${jobs[@]}" ;;
  # Every job runs on these, but those using credits: the workflow and its
  # actions, what decides which jobs run, the recipes, and the tools
  # hack/lib.sh pins. The weekly run on main runs those too (ci.yml).
  .github/* | hack/ci-changes.sh | justfile | hack/lib.sh) mark "$file" "${free[@]}" ;;
  # The shell job, which runs for every change, runs its test.
  hack/ci-changes-test.sh) ;;
  # The customer docs: Go's tests check the alerts' links into them, the web
  # app's tests and just generate read the examples in them, and the core
  # suite runs the connection guide's, the sources suite the custom sources
  # doc's, and the cdc suite the reading sources doc's, writing to a custom
  # source with the custom sources doc's Python example.
  site/content/docs/custom-sources.md) mark "$file" site go web e2e_sources e2e_cdc ;;
  site/content/docs/reading-sources.md) mark "$file" site go web e2e_cdc ;;
  site/content/docs/*) mark "$file" site go web e2e_core ;;
  site/*) mark "$file" site ;;
  # The console's tests of Snowflake destinations, which reach the test
  # account only when console_destinations says so (ci.yml).
  web/e2e/clerk/destinations.spec.ts) mark "$file" web go console e2e_core console_destinations ;;
  # The console's web app, built into the console's image, whose Playwright
  # tests the core suite runs too; just generate, which the Go job checks,
  # writes its API types and examples.
  web/*) mark "$file" web go console e2e_core ;;
  # The API the console serves and the web app's types are generated from.
  api/openapi.yaml) mark "$file" web go "${suites[@]}" console images ;;
  # The Bun and the Playwright browser the site, the web app and the core
  # suite's console test run on.
  hack/bun.sh | hack/playwright-install.sh) mark "$file" site web go console e2e_core ;;
  terraform/* | hack/terraform.sh) mark "$file" terraform ;;
  # The Snowflake destination's code and its sink's, what the sink counts
  # Postgres with, the driver it is built on, and the scripts that run its tests.
  internal/snowflake/* | internal/sink/* | internal/rowcount/* | go.mod | go.sum | hack/go-test.sh | hack/snowflake-test.sh) mark "$file" go snowflake "${suites[@]}" e2e_destinations console images ;;
  # The comparison the debezium suite runs, and the classifier it builds on.
  internal/cdc/schemachange/debezium* | internal/cdc/schemachange/testdata/debezium/* | cmd/debeziumschemas/*) mark "$file" go e2e_debezium ;;
  internal/cdc/schemachange/*.go) mark "$file" go "${suites[@]}" e2e_destinations e2e_debezium console images ;;
  # The rest of what lands a source's tables in Snowflake: the sink's
  # command and image, the sources and the resources of both, the
  # controllers that run them, the registry and its gateway a custom
  # source's schemas come through, the template that renders their
  # runtimes, the stand-in database, and the commands that print the SQL
  # the destinations suite runs as the customer and write its custom
  # source's topics.
  cmd/sink/* | images/sink/* | internal/cdc/* | internal/tail/* | api/v1alpha1/snowflakedestination* | api/v1alpha1/postgressource* | \
    api/v1alpha1/customsource* | cmd/registry-gateway/* | internal/registrygateway/* | internal/controller/registrygateways* | images/registry-gateway/* | internal/provisioning/templates/* | \
    internal/controller/snowflakedestination* | internal/controller/destination* | internal/controller/postgressource* | \
    internal/controller/customsource* | internal/controller/resyncs* | internal/controller/snapshot* | deploy/base/source-postgres/* | \
    cmd/cdcsql/* | cmd/snowflakesql/* | cmd/customwriter/*)
    mark "$file" go "${suites[@]}" e2e_destinations console images
    ;;
  # The console's API of sources, through which its destination tests add
  # the source they land. The destinations suite adds its own with kubectl.
  internal/console/source_handlers.go | internal/console/sources.go)
    mark "$file" go "${suites[@]}" console images console_destinations
    ;;
  # What only the cdc suite's hanging transaction test runs.
  cmd/hangtxn/*) mark "$file" go e2e_cdc ;;
  # The Kafka and Connect images run in every cluster on kind, and carry
  # the sources' changes to the sink.
  images/kafka/* | hack/kafka-image-test.sh) mark "$file" kafka_image "${suites[@]}" e2e_destinations console ;;
  images/connect/* | hack/connect-image-test.sh | hack/RegistryStallTest.java | hack/UnwritableNumericsTest.java | hack/ExplicitNullsTest.java) mark "$file" connect_image "${suites[@]}" e2e_destinations e2e_debezium console ;;
  # What only the destinations suite's tests source.
  hack/snowflake-lib.sh) mark "$file" e2e_destinations ;;
  # The scripts of one suite or two (hack/e2e.sh), and what only they use.
  hack/smoke-test.sh) mark "$file" go "${suites[@]}" console images ;;
  hack/*-test.sh | hack/kafka-with.sh | hack/custom-writer.sh | hack/Transaction.java | hack/host-dns.sh | hack/load.sh)
    case ${file#hack/} in
    chaos-test.sh) mark "$file" e2e_chaos ;;
    failover-test.sh | alerting-test.sh) mark "$file" e2e_failover ;;
    load.sh) mark "$file" e2e_failover e2e_chaos ;;
    usage-test.sh) mark "$file" e2e_core e2e_failover ;;
    cdc-test.sh | cdc-recovery-test.sh | hanging-transaction-test.sh | reading-sources-test.sh) mark "$file" e2e_cdc ;;
    custom-source-test.sh | custom-source-examples-test.sh) mark "$file" e2e_sources ;;
    snowflake-sink-test.sh | snowflake-exactly-once-test.sh | snowflake-streaming-test.sh | snowflake-row-count-test.sh | snowflake-custom-sink-test.sh) mark "$file" e2e_destinations ;;
    cdc-alerts-test.sh | cdc-schema-test.sh | custom-schema-test.sh) mark "$file" e2e_alerts ;;
    debezium-upgrade-test.sh) mark "$file" e2e_debezium ;;
    # The core suite's lag test and the console's signed-in tests run
    # Kafka's tools with these.
    kafka-with.sh | Transaction.java) mark "$file" e2e_core console ;;
    # The console's destination tests write a custom source's topic with it.
    custom-writer.sh) mark "$file" console console_destinations ;;
    metrics-test.sh | deletion-protection-test.sh | agent-test.sh | lag-test.sh | \
      client-telemetry-test.sh | console-access-test.sh | console-test.sh | tiered-storage-test.sh | replay-test.sh | \
      host-access-test.sh | host-dns.sh | connecting-guide-test.sh | postgres-test.sh | cdc-runtime-test.sh)
      mark "$file" e2e_core
      ;;
    *) mark "$file" go "${suites[@]}" console images ;;
    esac
    ;;
  # The runbook and the timeline, whose sections the alerts link, and the
  # metrics' labels, which describe each metric the alerts use, all of which
  # Go's tests check.
  docs/runbook.md | docs/timeline.md | docs/metrics-labels.md) mark "$file" go ;;
  # The other docs and notes, which only the text checks read, and the
  # alerts' tests, which only the alerting check runs; both run for every
  # change.
  docs/* | *.md | hack/alerting-tests/*) ;;
  # The platform: Go, the manifests, the scripts, and the images built from
  # Go.
  *) mark "$file" go "${suites[@]}" console images ;;
  esac
done <<<"$files"

# The console's destination tests land a source whenever the destinations
# suite runs, as what changes its results can change theirs.
[[ ${need[e2e_destinations]} == false ]] || mark "${why[e2e_destinations]}" console_destinations

# A push runs every job, those using credits and the debezium suite as its
# files need them.
if [[ $all_but_credits == true ]]; then
  mark --all "${pushed[@]}"
fi

if [[ ${SNOWFLAKE_TESTS:-on} == off ]]; then
  for job in "${credits[@]}"; do need[$job]=false; done
fi

run=()
for suite in "${suites[@]}" e2e_destinations e2e_debezium; do
  [[ ${need[$suite]} == false ]] || run+=("\"${suite#e2e_}\"")
done

for job in "${jobs[@]}"; do
  echo "$job=${need[$job]}"
  if [[ ${need[$job]} == true ]]; then
    echo "$job: needed for ${why[$job]}" >&2
  else
    echo "$job: not needed" >&2
  fi
done
echo "e2e_suites=[$(IFS=,; echo "${run[*]}")]"
