package alerts

import (
	"os"
	"testing"
	"time"
)

// The schema change rules run here on a VictoriaMetrics that holds the
// series the source controller exports, as the end-to-end tests stage no
// schema change; like the Snowflake rules' test, it needs
// CHANGEPORT_VICTORIA_METRICS_URL (hack/usage-test.sh).
func TestSourceSchemaChangeRulesAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	var postgres, custom Rule
	for _, r := range load(t) {
		switch r.Alert {
		case "PostgresSourceSchemaChangeBreaking":
			postgres = r
		case "CustomSourceSchemaChangeBreaking":
			custom = r
		}
	}
	if postgres.Expr == "" || custom.Expr == "" {
		t.Fatal("no rule PostgresSourceSchemaChangeBreaking or CustomSourceSchemaChangeBreaking")
	}
	now := time.Now().Truncate(time.Second)
	provisioner := func(name string, labels map[string]string) map[string]string {
		m := map[string]string{"__name__": name, "job": "changeport-provisioner", "cluster": "c1", "env": "test"}
		for k, v := range labels {
			m[k] = v
		}
		return m
	}
	changes := func(source, table, severity string, n float64) series {
		return scraped(provisioner("changeport_source_schema_changes_unacknowledged",
			map[string]string{"kind": "postgres", "source": source, "table": table, "severity": severity}), now, 10*time.Minute, 0, constant(n))
	}
	topicChanges := func(topic, severity string, n float64) series {
		return scraped(provisioner("changeport_source_schema_changes_unacknowledged",
			map[string]string{"kind": "custom", "topic": topic, "severity": severity}), now, 10*time.Minute, 0, constant(n))
	}
	on := func(alert string) series {
		return scraped(provisioner("changeport_alert_threshold", map[string]string{"alert": alert}), now, 10*time.Minute, 0, constant(1))
	}
	staged := []series{
		// shop's orders has a breaking change and a dangerous one, and its
		// lines only cautious ones; billing's items and notes a dangerous
		// one each; audit's log only a cautious one.
		changes("shop", "public.orders", "Breaking", 1), changes("shop", "public.orders", "Dangerous", 1),
		changes("shop", "public.lines", "Caution", 2),
		changes("billing", "public.items", "Dangerous", 1), changes("billing", "public.notes", "Breaking", 1),
		changes("audit", "public.log", "Caution", 1),
		// Of the topics custom sources write, orders has a dangerous change
		// and a breaking one, and clicks only cautious ones.
		topicChanges("orders", "Dangerous", 1), topicChanges("orders", "Breaking", 1), topicChanges("clicks", "Caution", 3),
	}
	tenant := importInto(t, base, append(staged, on(postgres.Alert), on(custom.Alert))...)
	source := func(m map[string]string) string { return m["source"] }
	topic := func(m map[string]string) string { return m["kind"] + "/" + m["topic"] }
	fires := func(rule Rule, want int, key func(map[string]string) string) map[string]float64 {
		var got map[string]float64
		// Imports take a moment to be searchable.
		for range 30 {
			if got = evaluate(t, base, rule.Expr, now, tenant, key); len(got) >= want {
				break
			}
			time.Sleep(time.Second)
		}
		return got
	}
	// One alert per source, as the customer's notifications group them,
	// counting its tables.
	if got := fires(postgres, 2, source); len(got) != 2 || got["shop"] != 1 || got["billing"] != 2 {
		t.Errorf("fires for %v, want shop with 1 table and billing with 2", got)
	}
	if got := fires(custom, 1, topic); len(got) != 1 || got["custom/orders"] != 2 {
		t.Errorf("fires for %v, want topic orders alone, with its 2 changes", got)
	}

	// With the alerts off, there is no threshold, and they never fire.
	off := importInto(t, base, staged...)
	for range 30 {
		if len(evaluate(t, base, "changeport_source_schema_changes_unacknowledged", now, off, func(m map[string]string) string {
			return m["source"] + "/" + m["table"] + "/" + m["topic"] + "/" + m["severity"]
		})) == len(staged) {
			break
		}
		time.Sleep(time.Second)
	}
	for _, rule := range []Rule{postgres, custom} {
		if got := evaluate(t, base, rule.Expr, now, off, topic); len(got) != 0 {
			t.Errorf("%s fires for %v with the alert off", rule.Alert, got)
		}
	}
}

// TestSourceBehindRuleAgainstVictoriaMetrics: a source that has not read its
// database for longer than the customer's threshold alerts while it runs,
// and one the customer paused does not.
func TestSourceBehindRuleAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	var rule Rule
	for _, r := range load(t) {
		if r.Alert == "PostgresSourceBehind" {
			rule = r
		}
	}
	now := time.Now().Truncate(time.Second)
	exported := func(name string, labels map[string]string, value float64) series {
		m := map[string]string{"__name__": name, "job": "changeport-provisioner", "cluster": "c1", "env": "test"}
		for k, v := range labels {
			m[k] = v
		}
		return scraped(m, now, 10*time.Minute, 0, constant(value))
	}
	var staged []series
	source := func(name, phase string, behind float64) {
		staged = append(staged, exported("changeport_source_behind_seconds", map[string]string{"source": name}, behind))
		for _, p := range []string{"Snapshotting", "Streaming", "Stopped"} {
			value := 0.0
			if p == phase {
				value = 1
			}
			staged = append(staged, exported("changeport_source_phase", map[string]string{"source": name, "phase": p}, value))
		}
	}
	source("stuck", "Streaming", 1200)
	source("copying", "Snapshotting", 1200)
	source("reading", "Streaming", 0)
	source("slow", "Streaming", 600)
	source("paused", "Stopped", 1200)
	bySource := func(m map[string]string) string { return m["source"] }
	fires := func(tenant string) map[string]float64 {
		for range 30 {
			if len(evaluate(t, base, "changeport_source_behind_seconds", now, tenant, bySource)) == 5 {
				break
			}
			time.Sleep(time.Second)
		}
		return evaluate(t, base, rule.Expr, now, tenant, bySource)
	}
	threshold := exported("changeport_alert_threshold", map[string]string{"alert": rule.Alert}, 900)
	if got := fires(importInto(t, base, append(staged, threshold)...)); len(got) != 2 || got["stuck"] != 1200 || got["copying"] != 1200 {
		t.Errorf("%s fires for %v, want stuck and copying at 1200", rule.Alert, got)
	}
	if got := fires(importInto(t, base, staged...)); len(got) != 0 {
		t.Errorf("%s fires for %v with the alert off", rule.Alert, got)
	}
}

// TestNumbersLeftOutRuleAgainstVictoriaMetrics: a source with a number that
// was left out in the last day alerts once, counting its columns, also after
// the Connect worker restarted and forgot them.
func TestNumbersLeftOutRuleAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	var rule Rule
	for _, r := range load(t) {
		if r.Alert == "PostgresSourceNumbersLeftOut" {
			rule = r
		}
	}
	now := time.Now().Truncate(time.Second)
	exported := func(name string, labels map[string]string, end time.Time, value float64) series {
		m := map[string]string{"__name__": name, "cluster": "c1", "env": "test"}
		for k, v := range labels {
			m[k] = v
		}
		return scraped(m, end, 10*time.Minute, 0, constant(value))
	}
	number := func(source, table, column, lost string, last, end time.Time) series {
		return exported("changeport_source_unwritable_numeric_timestamp_seconds",
			map[string]string{"source": source, "schema": "public", "table": table, "column": column, "lost": lost}, end, float64(last.Unix()))
	}
	staged := []series{
		// shop's worker restarted two hours ago, after which one of its
		// columns had another.
		number("shop", "orders", "total", "value", now.Add(-3*time.Hour), now.Add(-2*time.Hour)),
		number("shop", "orders", "total", "value", now.Add(-time.Hour), now),
		number("shop", "rates", "id", "row", now.Add(-3*time.Hour), now.Add(-2*time.Hour)),
		// billing's last one was two days ago, on a worker that runs since.
		number("billing", "items", "price", "value", now.Add(-48*time.Hour), now),
		// gone was deleted.
		number("gone", "items", "price", "value", now.Add(-time.Hour), now.Add(-30*time.Minute)),
	}
	for _, source := range []string{"shop", "billing"} {
		staged = append(staged, exported("changeport_source_phase", map[string]string{"source": source, "phase": "Streaming"}, now, 1),
			exported("changeport_source_phase", map[string]string{"source": source, "phase": "Failed"}, now, 0))
	}
	bySource := func(m map[string]string) string { return m["source"] }
	fires := func(tenant string) map[string]float64 {
		for range 30 {
			if len(evaluate(t, base, "changeport_source_phase", now, tenant, func(m map[string]string) string { return m["source"] + m["phase"] })) == 4 {
				break
			}
			time.Sleep(time.Second)
		}
		return evaluate(t, base, rule.Expr, now, tenant, bySource)
	}
	on := exported("changeport_alert_threshold", map[string]string{"alert": rule.Alert}, now, 1)
	if got := fires(importInto(t, base, append(staged, on)...)); len(got) != 1 || got["shop"] != 2 {
		t.Errorf("%s fires for %v, want shop with 2 columns", rule.Alert, got)
	}
	if got := fires(importInto(t, base, staged...)); len(got) != 0 {
		t.Errorf("%s fires for %v with the alert off", rule.Alert, got)
	}
}
