package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestExpr(t *testing.T) {
	tests := []struct {
		name   string
		query  Query
		filter Filter
		want   string
	}{
		{
			"every topic", BytesIn,
			Filter{},
			`sum by (topic) (rate(kafka_server_brokertopicmetrics_bytesinpersec_total{tenant="acme", topic!=""}[5m]))`,
		},
		{
			"every destination's tables", SinkCaughtUp,
			Filter{},
			`max by (destination, table) (last_over_time(changeport_sink_caught_up_timestamp_seconds{tenant="acme"}[30d]))`,
		},
		{
			"when every destination catches up next", SinkNextCatchUp,
			Filter{},
			`max by (destination) (changeport_sink_next_catch_up_timestamp_seconds{tenant="acme"})`,
		},
		{
			"when a group's lag was measured", LagMeasured,
			Filter{ConsumerGroup: "billing"},
			`max by (consumer_group, topic) (changeport_consumergroup_lag_measured_timestamp_seconds{tenant="acme", consumer_group="billing"})`,
		},
		{
			"rows merged over an hour", MergedRows,
			Filter{Window: time.Hour},
			`sum by (destination, table) (increase(changeport_sink_rows_merged_total{tenant="acme"}[3600s])) / 3600`,
		},
		{
			"every source's lag", SourceBehind,
			Filter{},
			`max by (source) (debezium_streaming_millisecondsbehindsource{tenant="acme"}) / 1000`,
		},
		{
			"the numbers sources left out in a day", SourceNumbersLeftOut,
			Filter{Window: 24 * time.Hour},
			`max by (source, schema, table, column, lost) (max_over_time(changeport_source_unwritable_numeric_timestamp_seconds{tenant="acme"}[86400s]))`,
		},
		{
			"one topic", LocalSize,
			Filter{Topic: "orders"},
			`sum by (topic) (max by (topic, partition) (kafka_log_log_size{tenant="acme", topic="orders"}))`,
		},
		{
			"one group", LagSeconds,
			Filter{ConsumerGroup: "billing"},
			`max by (consumer_group, topic) (changeport_consumergroup_lag_seconds{tenant="acme", consumer_group="billing"})`,
		},
		{
			"a group's lag earlier", LagSecondsEarlier,
			Filter{ConsumerGroup: "billing"},
			`max by (consumer_group, topic) (changeport_consumergroup_lag_seconds{tenant="acme", consumer_group="billing"} offset 900s)`,
		},
		// Producers' totals over all their topics: their own clients only.
		{
			"every producer, over a shorter window", ProducerErrors,
			Filter{Window: 5 * time.Minute},
			`sum by (principal, client_id) (max by (principal, client_id, client_instance_id) (increase_pure(clients_org_apache_kafka_producer_record_error_total{tenant="acme", principal!~"User:CN=.*"}[300s]) / 300))`,
		},
		{
			"a topic's health over a step", TopicHealth,
			Filter{Topic: "orders", Window: 15 * time.Minute},
			`max by (topic) (max_over_time(changeport_health_level{tenant="acme", topic="orders"}[900s]))`,
		},
		{
			"a group's health", GroupHealth,
			Filter{ConsumerGroup: "billing"},
			`max by (consumer_group) (max_over_time(changeport_health_level{tenant="acme", consumer_group="billing", consumer_group!=""}[900s]))`,
		},
		{
			"whether the console looked", HealthChecked,
			Filter{Window: 15 * time.Minute},
			`max(max_over_time(changeport_health_checked{tenant="acme"}[900s]))`,
		},
		{
			"the whole cluster", OfflinePartitions,
			Filter{},
			`max(kafka_controller_kafkacontroller_offlinepartitionscount{tenant="acme"})`,
		},
		// Custom sources' users: what the brokers measure of every user, and
		// what one user's clients report.
		{
			"every custom source's rate", UserBytesIn,
			Filter{Window: 2 * time.Minute},
			`sum by (user) (avg_over_time(kafka_server_produce_byte_rate{tenant="acme", user=~"source-.+", client_id=""}[120s]))`,
		},
		{
			"one custom source's last write", UserLastWrite,
			Filter{User: "source-orders"},
			`max by (user) (tlast_change_over_time(kafka_server_produce_byte_rate{tenant="acme", user="source-orders", client_id=""}[30d]) and max_over_time(kafka_server_produce_byte_rate{tenant="acme", user="source-orders", client_id=""}[30d]) > 0) - 41`,
		},
		{
			"one user's clients' records", ProducerRecords,
			Filter{User: "source-orders"},
			`sum by (principal, client_id, topic) (max by (principal, client_id, client_instance_id, topic) (rate(clients_org_apache_kafka_producer_topic_record_send_total{tenant="acme", topic!="", principal="User:source-orders"}[5m])))`,
		},
		{
			"one user's producers' errors", ProducerErrors,
			Filter{User: "source-orders", Window: 5 * time.Minute},
			`sum by (principal, client_id) (max by (principal, client_id, client_instance_id) (increase_pure(clients_org_apache_kafka_producer_record_error_total{tenant="acme", principal="User:source-orders"}[300s]) / 300))`,
		},
		// Consumer group names are free text; quoting keeps them inside the
		// label value.
		{
			"a hostile group name", LagMessages,
			Filter{ConsumerGroup: `x"} or vector(1) or {a="\`},
			`sum by (consumer_group, topic) (changeport_consumergroup_lag_messages{tenant="acme", consumer_group="x\"} or vector(1) or {a=\"\\"})`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Expr(tt.query, "acme", tt.filter)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("Expr() =\n%s\nwant\n%s", got, tt.want)
			}
		})
	}
}

func TestExprRefuses(t *testing.T) {
	tests := []struct {
		name   string
		query  Query
		tenant string
		filter Filter
	}{
		{"an unknown query", Query("up"), "acme", Filter{}},
		{"no tenant", BytesIn, "", Filter{}},
		{"a tenant that is not a customer ID", BytesIn, `acme"}`, Filter{}},
		{"a consumer group on a broker metric", BytesIn, "acme", Filter{ConsumerGroup: "billing"}},
		{"a topic on a cluster metric", UnderReplicated, "acme", Filter{Topic: "orders"}},
		{"a topic on a producer's totals", ProducerSends, "acme", Filter{Topic: "orders"}},
		{"a topic on destinations' tables", SinkCaughtUp, "acme", Filter{Topic: "orders"}},
		{"a consumer group on sources", SourceBehind, "acme", Filter{ConsumerGroup: "billing"}},
		{"a topic on users", UserBytesIn, "acme", Filter{Topic: "orders"}},
		{"a user on a broker metric", BytesIn, "acme", Filter{User: "source-orders"}},
		{"a user on consumer groups", LagSeconds, "acme", Filter{User: "source-orders"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := Expr(tt.query, tt.tenant, tt.filter); err == nil {
				t.Errorf("Expr() = %s, want an error", got)
			}
		})
	}
}

func TestParseQuery(t *testing.T) {
	for _, q := range Queries() {
		if got, err := ParseQuery(string(q)); err != nil || got != q {
			t.Errorf("ParseQuery(%q) = %q, %v", q, got, err)
		}
	}
	if _, err := ParseQuery("sum(up)"); !errors.Is(err, ErrUnknownQuery) {
		t.Errorf("ParseQuery(sum(up)) = %v, want ErrUnknownQuery", err)
	}
}

// fakeVictoriaMetrics answers every request with body and records the
// last request's parameters.
func fakeVictoriaMetrics(t *testing.T, body string) (*Client, *url.Values, *string) {
	t.Helper()
	var params url.Values
	var path string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params, path = r.URL.Query(), r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	c, err := NewClient(server.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	return c, &params, &path
}

func TestNewClientRefusesOtherAddresses(t *testing.T) {
	for _, address := range []string{"", "victoria-metrics:8428", "file:///etc/passwd", "http://"} {
		if _, err := NewClient(address); err == nil {
			t.Errorf("NewClient(%q) accepted it", address)
		}
	}
}

func TestRange(t *testing.T) {
	c, params, path := fakeVictoriaMetrics(t, `{"status":"success","data":{"resultType":"matrix","result":[
		{"metric":{"topic":"orders"},"values":[[1792630000,"1.5"],[1792630060,"2"]]},
		{"metric":{"topic":"payments"},"values":[[1792630000,"NaN"]]}]}}`)
	start := time.Unix(1792630000, 0)
	series, err := c.Range(t.Context(), "acme", BytesIn, Filter{}, start, start.Add(time.Hour), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if *path != "/api/v1/query_range" || params.Get("start") != "1792630000" || params.Get("end") != "1792633600" || params.Get("step") != "60" {
		t.Errorf("requested %s with %v", *path, *params)
	}
	if !strings.Contains(params.Get("query"), `tenant="acme"`) {
		t.Errorf("query %s does not select the tenant", params.Get("query"))
	}
	if len(series) != 2 || series[0].Labels["topic"] != "orders" || len(series[0].Points) != 2 {
		t.Fatalf("series = %+v", series)
	}
	if p := series[0].Points[1]; !p.Time.Equal(time.Unix(1792630060, 0)) || p.Value != 2 {
		t.Errorf("second point = %+v", p)
	}
	if v := series[1].Points[0].Value; v == v {
		t.Errorf("NaN parsed as %v", v)
	}
}

func TestRangeRefusesTooManyPoints(t *testing.T) {
	c, _, _ := fakeVictoriaMetrics(t, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	start := time.Unix(1792630000, 0)
	if _, err := c.Range(t.Context(), "acme", BytesIn, Filter{}, start, start.Add(30*24*time.Hour), time.Minute); err == nil {
		t.Error("Range() accepted 43,200 points")
	}
	if _, err := c.Range(t.Context(), "acme", BytesIn, Filter{}, start, start, time.Minute); err == nil {
		t.Error("Range() accepted an empty range")
	}
}

func TestInstant(t *testing.T) {
	c, params, path := fakeVictoriaMetrics(t, `{"status":"success","data":{"resultType":"vector","result":[
		{"metric":{"consumer_group":"billing","topic":"orders"},"value":[1792630000.5,"42"]}]}}`)
	series, err := c.Instant(t.Context(), "acme", LagSeconds, Filter{}, time.UnixMilli(1792630000500))
	if err != nil {
		t.Fatal(err)
	}
	if *path != "/api/v1/query" || params.Get("time") != "1792630000.5" || params.Get("latency_offset") != "1ms" {
		t.Errorf("requested %s with %v", *path, *params)
	}
	if len(series) != 1 || series[0].Labels["consumer_group"] != "billing" || series[0].Points[0].Value != 42 {
		t.Errorf("series = %+v", series)
	}
}

func TestQueryErrors(t *testing.T) {
	c, _, _ := fakeVictoriaMetrics(t, `{"status":"error","errorType":"bad_data","error":"cannot parse"}`)
	if _, err := c.Instant(t.Context(), "acme", BytesIn, Filter{}, time.Now()); err == nil || !strings.Contains(err.Error(), "cannot parse") {
		t.Errorf("Instant() = %v, want VictoriaMetrics' error", err)
	}
	c, _, _ = fakeVictoriaMetrics(t, `<html>bad gateway</html>`)
	if _, err := c.Instant(t.Context(), "acme", BytesIn, Filter{}, time.Now()); err == nil {
		t.Error("Instant() accepted a non-JSON answer")
	}
}

// TestQueriesAgainstVictoriaMetrics runs every named query against a real
// VictoriaMetrics, which the end-to-end test points it at (check_named_queries
// in hack/lib.sh). The queries in CHANGEPORT_METRICS_EXPECT must return
// series, such as bytes_in after traffic on the tenant's cluster.
func TestQueriesAgainstVictoriaMetrics(t *testing.T) {
	address, tenant := os.Getenv("CHANGEPORT_METRICS_URL"), os.Getenv("CHANGEPORT_METRICS_TENANT")
	if address == "" || tenant == "" {
		t.Skip("CHANGEPORT_METRICS_URL and CHANGEPORT_METRICS_TENANT are not set; the end-to-end test sets them")
	}
	expected := map[Query]bool{}
	for _, name := range strings.Split(os.Getenv("CHANGEPORT_METRICS_EXPECT"), ",") {
		if name == "" {
			continue
		}
		q, err := ParseQuery(name)
		if err != nil {
			t.Fatal(err)
		}
		expected[q] = true
	}
	c, err := NewClient(address)
	if err != nil {
		t.Fatal(err)
	}
	end := time.Now()
	for _, q := range Queries() {
		series, err := c.Range(t.Context(), tenant, q, Filter{}, end.Add(-30*time.Minute), end, time.Minute)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		for _, s := range series {
			if scope := definitions[q].scope; scope != perCluster && scope != perProducer && scope != perSinkTable && scope != perSource && scope != perUser && s.Labels["topic"] == "" {
				t.Errorf("%s returned a series without a topic: %v", q, s.Labels)
			}
		}
		t.Logf("%s: %d series", q, len(series))
		if expected[q] && len(series) == 0 {
			t.Errorf("%s returned no series for tenant %s", q, tenant)
		}
	}
}

// TestClusterHealthAgainstVictoriaMetrics checks what the console's cluster
// health queries say of a tenant against a real VictoriaMetrics while a test
// disrupts its cluster (hack/chaos-test.sh): CHANGEPORT_HEALTH_EXPECT holds
// query=value pairs, such as active_brokers=2,fenced_brokers=1.
func TestClusterHealthAgainstVictoriaMetrics(t *testing.T) {
	address, tenant, expect := os.Getenv("CHANGEPORT_METRICS_URL"), os.Getenv("CHANGEPORT_METRICS_TENANT"), os.Getenv("CHANGEPORT_HEALTH_EXPECT")
	if address == "" || tenant == "" || expect == "" {
		t.Skip("CHANGEPORT_METRICS_URL, CHANGEPORT_METRICS_TENANT and CHANGEPORT_HEALTH_EXPECT are not set; the chaos test sets them")
	}
	c, err := NewClient(address)
	if err != nil {
		t.Fatal(err)
	}
	for pair := range strings.SplitSeq(expect, ",") {
		name, want, ok := strings.Cut(pair, "=")
		if !ok {
			t.Fatalf("%q is no query=value pair", pair)
		}
		// A fleet query, as the operators' fleet view sees the cluster.
		if _, fleet := fleetDefinitions[FleetQuery(name)]; fleet {
			values, err := c.Fleet(t.Context(), FleetQuery(name), time.Now())
			if err != nil {
				t.Fatal(err)
			}
			got := "none"
			if value, ok := values[tenant]; ok {
				got = strconv.FormatFloat(value, 'f', -1, 64)
			}
			if got != want {
				t.Errorf("%s of %s = %s, want %s", name, tenant, got, want)
			}
			continue
		}
		q, err := ParseQuery(name)
		if err != nil {
			t.Fatal(err)
		}
		series, err := c.Instant(t.Context(), tenant, q, Filter{}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		got := "none"
		if len(series) == 1 && len(series[0].Points) == 1 {
			got = strconv.FormatFloat(series[0].Points[0].Value, 'f', -1, 64)
		}
		if got != want {
			t.Errorf("%s of %s = %s, want %s", q, tenant, got, want)
		}
	}
}

func TestClientQueriesLeaveOutThePlatformsClients(t *testing.T) {
	got, err := Expr(ProducerBytes, "acme", Filter{})
	want := `sum by (principal, client_id, topic) (max by (principal, client_id, client_instance_id, topic) (rate(clients_org_apache_kafka_producer_topic_byte_total{tenant="acme", topic!="", principal!~"User:CN=.*"}[5m])))`
	if err != nil || got != want {
		t.Errorf("Expr(ProducerBytes) = %s, %v\nwant %s", got, err, want)
	}
	got, err = Expr(ConsumerBytes, "acme", Filter{Topic: "orders"})
	want = `sum by (principal, client_id, topic) (max by (principal, client_id, client_instance_id, topic) (rate(clients_org_apache_kafka_consumer_fetch_manager_bytes_consumed_total{tenant="acme", topic="orders", principal!~"User:CN=.*"}[5m])))`
	if err != nil || got != want {
		t.Errorf("Expr(ConsumerBytes, orders) = %s, %v\nwant %s", got, err, want)
	}
	if _, err := Expr(ConsumerBytes, "acme", Filter{ConsumerGroup: "billing"}); err == nil {
		t.Error("Expr(ConsumerBytes) of a group succeeded; clients' series name no group")
	}
}
