package alerts

import (
	"os"
	"testing"
	"time"
)

// The schema change rule runs here on a VictoriaMetrics that holds the
// series the source controller exports, as the end-to-end tests stage no
// schema change; like the Snowflake rules' test, it needs
// CHANGEPORT_VICTORIA_METRICS_URL (hack/usage-test.sh).
func TestSourceSchemaChangeRuleAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	var rule Rule
	for _, r := range load(t) {
		if r.Alert == "PostgresSourceSchemaChangeBreaking" {
			rule = r
		}
	}
	if rule.Expr == "" {
		t.Fatal("no rule PostgresSourceSchemaChangeBreaking")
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
			map[string]string{"source": source, "table": table, "severity": severity}), now, 10*time.Minute, 0, constant(n))
	}
	on := scraped(provisioner("changeport_alert_threshold", map[string]string{"alert": "PostgresSourceSchemaChangeBreaking"}), now, 10*time.Minute, 0, constant(1))
	staged := []series{
		// shop's orders has a breaking change and a dangerous one, and its
		// lines only cautious ones; billing's items and notes a dangerous
		// one each; audit's log only a cautious one.
		changes("shop", "public.orders", "Breaking", 1), changes("shop", "public.orders", "Dangerous", 1),
		changes("shop", "public.lines", "Caution", 2),
		changes("billing", "public.items", "Dangerous", 1), changes("billing", "public.notes", "Breaking", 1),
		changes("audit", "public.log", "Caution", 1),
	}
	tenant := importInto(t, base, append(staged, on)...)
	key := func(m map[string]string) string { return m["source"] }
	var got map[string]float64
	// Imports take a moment to be searchable.
	for range 30 {
		if got = evaluate(t, base, rule.Expr, now, tenant, key); len(got) >= 2 {
			break
		}
		time.Sleep(time.Second)
	}
	// One alert per source, as the customer's notifications group them,
	// counting its tables.
	if len(got) != 2 || got["shop"] != 1 || got["billing"] != 2 {
		t.Errorf("fires for %v, want shop with 1 table and billing with 2", got)
	}

	// With the alert off, there is no threshold, and it never fires.
	off := importInto(t, base, staged...)
	for range 30 {
		if len(evaluate(t, base, "changeport_source_schema_changes_unacknowledged", now, off, func(m map[string]string) string {
			return m["source"] + "/" + m["table"] + "/" + m["severity"]
		})) == 6 {
			break
		}
		time.Sleep(time.Second)
	}
	if got := evaluate(t, base, rule.Expr, now, off, key); len(got) != 0 {
		t.Errorf("fires for %v with the alert off", got)
	}
}
