package alerts

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/events"
)

var root = filepath.Join("..", "..")

func load(t *testing.T) []Rule {
	t.Helper()
	rules, err := Load(filepath.Join(root, "deploy", "base", "alerting", "rules"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) == 0 {
		t.Fatal("no alerting rules")
	}
	return rules
}

// anchors are the anchors of a document's sections, a path from the
// repository's root.
func anchors(t *testing.T, document string) []string {
	t.Helper()
	file, err := os.Open(filepath.Join(root, document))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	var anchors []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if heading, ok := strings.CutPrefix(strings.TrimLeft(scanner.Text(), "#"), " "); ok && strings.HasPrefix(scanner.Text(), "##") {
			anchors = append(anchors, Anchor(heading))
		}
	}
	return anchors
}

const docsURL = "https://github.com/ReneP92/changeport/blob/main/docs/"

var metricName = regexp.MustCompile(`\b(changeport|debezium|kafka_connect)_[a-z_]+\b`)

func TestRules(t *testing.T) {
	// Operators' alerts link the runbook, and the timeline's its guide;
	// customers' link their section of the customer docs instead.
	documents := map[string][]string{
		"runbook.md": anchors(t, "docs/runbook.md"), "timeline.md": anchors(t, "docs/timeline.md"),
	}
	customerAlerts := anchors(t, "site/content/docs/alerts.md")
	documented, err := os.ReadFile(filepath.Join(root, "docs", "metrics-labels.md"))
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, rule := range load(t) {
		if !regexp.MustCompile(`^[A-Z][A-Za-z]+$`).MatchString(rule.Alert) || seen[rule.Alert] {
			t.Errorf("alert %q is not a unique CamelCase name", rule.Alert)
		}
		seen[rule.Alert] = true
		if rule.Expr == "" {
			t.Errorf("%s has no expression", rule.Alert)
		}
		// Only the Watchdog, which always fires, and the timeline's alerts,
		// which mark changes, neither page nor warn.
		timeline := rule.Labels["audience"] == events.TimelineAudience
		if severity := rule.Labels["severity"]; severity != "page" && severity != "warn" && ((rule.Alert != "Watchdog" && !timeline) || severity != "none") {
			t.Errorf("%s has severity %q, want page or warn", rule.Alert, severity)
		}
		if audience := rule.Labels["audience"]; audience != "operator" && audience != "customer" && !timeline {
			t.Errorf("%s has audience %q, want operator, customer or timeline", rule.Alert, audience)
		}
		// The provisioner records only the timeline's alerts it knows.
		if timeline && rule.Alert != events.ThrottlingAlert {
			t.Errorf("%s is for the timeline, which records only %s", rule.Alert, events.ThrottlingAlert)
		}
		// Customers' alerts link the customer docs, and everyone else's the
		// runbook.
		customer := rule.Labels["audience"] == "customer"
		link := "runbook"
		if customer {
			link = "docs"
		}
		for _, annotation := range []string{"summary", "description", link} {
			if rule.Annotations[annotation] == "" {
				t.Errorf("%s has no %s", rule.Alert, annotation)
			}
		}
		// Operators' alerts about a customer name it, and those about a
		// source, the source; those about the platform name what they can.
		// Customers' alerts go to the customer they are about.
		summary := rule.Annotations["summary"]
		if rule.Labels["audience"] == "operator" && rule.Labels["scope"] != "platform" && !strings.Contains(summary, "$labels.tenant") {
			t.Errorf("%s's summary does not name the tenant: %q", rule.Alert, summary)
		}
		// The alerts about a cluster's health, and only those, say so: the
		// fleet view counts them in its state (internal/console/fleet.go).
		if (rule.Group == "kafka") != (rule.Labels["scope"] == "cluster") {
			t.Errorf("%s is in group %s with scope %q; the kafka group's alerts, and only those, have scope cluster", rule.Alert, rule.Group, rule.Labels["scope"])
		}
		// Customers' alerts about their applications leave out the
		// platform's own consumer groups, topics and clients, as the console
		// does.
		if rule.Group == "customers" && !strings.Contains(rule.Expr, `consumer_group!~"changeport.*"`) &&
			!strings.Contains(rule.Expr, `topic!~"(?i)(_|changeport|strimzi|connect-).*"`) && !strings.Contains(rule.Expr, `principal!~"User:CN=.*"`) {
			t.Errorf("%s does not leave out the platform's own consumer groups, topics or clients", rule.Alert)
		}
		if rule.Group == "postgres-sources" && !strings.Contains(summary, "$labels.source") {
			t.Errorf("%s's summary does not name the source: %q", rule.Alert, summary)
		}
		if rule.Group == "custom-sources" && !strings.Contains(summary, "$labels.topic") {
			t.Errorf("%s's summary does not name the topic: %q", rule.Alert, summary)
		}
		// The customer's alerts about Snowflake destinations name the
		// destination; the operators' about the sink as a whole need not.
		if rule.Group == "snowflake-destinations" && customer && !strings.Contains(summary, "$labels.destination") {
			t.Errorf("%s's summary does not name the destination: %q", rule.Alert, summary)
		}
		if customer {
			// The customer docs are relative to their address, which the
			// console and the provisioner are given.
			if anchor, ok := strings.CutPrefix(rule.Annotations["docs"], "alerts.html#"); !ok || !slices.Contains(customerAlerts, anchor) {
				t.Errorf("%s's docs %q is no section of site/content/docs/alerts.md", rule.Alert, rule.Annotations["docs"])
			}
			if rule.Annotations["runbook"] != "" {
				t.Errorf("%s is for customers, but links the operators' runbook", rule.Alert)
			}
		} else {
			if rule.Annotations["docs"] != "" {
				t.Errorf("%s is for operators, but links the customer docs", rule.Alert)
			}
			document, anchor, _ := strings.Cut(strings.TrimPrefix(rule.Annotations["runbook"], docsURL), "#")
			if (document == "timeline.md") != timeline {
				t.Errorf("%s links %s; only the timeline's alerts, and all of them, link docs/timeline.md", rule.Alert, document)
			}
			if !strings.HasPrefix(rule.Annotations["runbook"], docsURL) || !slices.Contains(documents[document], anchor) {
				t.Errorf("%s's runbook %q is no section of docs/runbook.md or docs/timeline.md", rule.Alert, rule.Annotations["runbook"])
			}
		}
		for _, name := range metricName.FindAllString(rule.Expr, -1) {
			if !strings.Contains(string(documented), "`"+name+"`") {
				t.Errorf("%s uses %s, which docs/metrics-labels.md does not describe", rule.Alert, name)
			}
		}
	}
}

func TestAnchor(t *testing.T) {
	for heading, want := range map[string]string{
		"A lost replication slot":            "a-lost-replication-slot",
		"A source's database is unreachable": "a-sources-database-is-unreachable",
		"Upgrading Kafka":                    "upgrading-kafka",
	} {
		if got := Anchor(heading); got != want {
			t.Errorf("Anchor(%q) = %q, want %q", heading, got, want)
		}
	}
}

// TestRulesAgainstVictoriaMetrics evaluates every rule's expression for one
// customer, one of its Postgres sources or one topic, as the end-to-end
// tests run it (hack/lib.sh): each expression must work, and exactly the alerts of
// CHANGEPORT_ALERTS_FIRING must have a series for it, ignoring how long they
// must hold.
func TestRulesAgainstVictoriaMetrics(t *testing.T) {
	address, tenant := os.Getenv("CHANGEPORT_METRICS_URL"), os.Getenv("CHANGEPORT_ALERTS_TENANT")
	source, topic := os.Getenv("CHANGEPORT_ALERTS_SOURCE"), os.Getenv("CHANGEPORT_ALERTS_TOPIC")
	if address == "" || tenant == "" {
		t.Skip("CHANGEPORT_METRICS_URL and CHANGEPORT_ALERTS_TENANT are not set; the end-to-end test sets them")
	}
	var firing []string
	for alert := range strings.SplitSeq(os.Getenv("CHANGEPORT_ALERTS_FIRING"), ",") {
		if alert != "" {
			firing = append(firing, alert)
		}
	}
	for _, rule := range load(t) {
		series := query(t, address, rule.Expr)
		var mine []map[string]string
		for _, s := range series {
			if s["tenant"] == tenant && s["source"] == source && (topic == "" || s["topic"] == topic) {
				mine = append(mine, s)
			}
		}
		labels := []string{"tenant", "cluster", "env"}
		if source != "" {
			labels = append(labels, "source")
		}
		for _, s := range mine {
			for _, label := range labels {
				if s[label] == "" {
					t.Errorf("%s has a series without %s: %v", rule.Alert, label, s)
				}
			}
		}
		if want := slices.Contains(firing, rule.Alert); want != (len(mine) > 0) {
			t.Errorf("%s fires for %s %s%s: %t, want %t", rule.Alert, tenant, source, topic, len(mine) > 0, want)
		}
	}
}

func query(t *testing.T, address, expr string) []map[string]string {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, address+"/api/v1/query?query="+url.QueryEscape(expr), http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &result); err != nil || result.Status != "success" {
		t.Fatalf("%s: %s %s", expr, result.Error, body)
	}
	series := make([]map[string]string, len(result.Data.Result))
	for i, r := range result.Data.Result {
		series[i] = r.Metric
	}
	return series
}
