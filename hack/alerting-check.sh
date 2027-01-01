#!/usr/bin/env bash
# Validates the alerting configuration with the tools of the pinned images:
# vmalert parses every rule of deploy/base/alerting/rules (expressions and
# annotation templates) and evaluates them in the situations of
# hack/alerting-tests, and amtool checks Alertmanager's configuration, of the
# EKS environments and of kind.
# Usage: hack/alerting-check.sh
# shellcheck source=lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

image() { sed -n "s|^ *image: \(.*$1.*\)|\1|p" "$ROOT/deploy/base/alerting/alerting.yaml" | head -1; }
vmalert=$(image vmalert)
alertmanager=$(image alertmanager)
[[ -n $vmalert && -n $alertmanager ]] || die "cannot find the images in deploy/base/alerting/alerting.yaml"
# vmalert's own test runner, of the same version.
vmalert_tool=${vmalert/vmalert:/vmalert-tool:}
pull_images "$vmalert" "$vmalert_tool" "$alertmanager"

output=$(mktemp)
trap 'rm -f "$output"' EXIT
docker run --rm -v "$ROOT/deploy/base/alerting/rules:/rules:ro" "$vmalert" -dryRun -rule='/rules/*.yaml' >"$output" 2>&1 ||
  die "vmalert refuses the rules:"$'\n'"$(grep -E 'error|fatal' "$output")"
log "vmalert parses every rule of deploy/base/alerting/rules"
docker run --rm -v "$ROOT/deploy/base/alerting/rules:/rules:ro" -v "$ROOT/hack/alerting-tests:/tests:ro" "$vmalert_tool" \
  unittest --files='/tests/*.yaml' >"$output" 2>&1 || die "the rules do not alert as hack/alerting-tests expects:"$'\n'"$(<"$output")"
log "The rules alert as hack/alerting-tests expects"
for config in deploy/base/alerting/alertmanager.yaml deploy/overlays/kind/alertmanager.yaml; do
  docker run --rm -v "$ROOT/$(dirname "$config"):/config:ro" --entrypoint amtool "$alertmanager" \
    check-config "/config/$(basename "$config")" >/dev/null || die "amtool refuses $config"
done
log "amtool accepts Alertmanager's configuration of the EKS environments and of kind"
