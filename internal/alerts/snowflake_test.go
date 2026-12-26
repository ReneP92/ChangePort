package alerts

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"
)

// The Snowflake destinations' rules run here on a VictoriaMetrics that holds
// series as the sink, the provisioner and the scrapes report them, in
// situations hard to stage on kind: tables days behind, a sink that
// restarted, or one that keeps restarting. They need a VictoriaMetrics to
// import into, at CHANGEPORT_VICTORIA_METRICS_URL (hack/usage-test.sh), and
// remove what they imported.

// series is one series to import, in VictoriaMetrics' JSON line format.
type series struct {
	Metric     map[string]string `json:"metric"`
	Values     []float64         `json:"values"`
	Timestamps []int64           `json:"timestamps"`
}

// scraped is a series scraped every 30 seconds from from to to, before now,
// whose value at each scrape value gives, from the time of the scrape.
func scraped(metric map[string]string, now time.Time, from, to time.Duration, value func(at time.Time) float64) series {
	s := series{Metric: metric}
	for ago := from; ago >= to; ago -= 30 * time.Second {
		at := now.Add(-ago)
		s.Values = append(s.Values, value(at))
		s.Timestamps = append(s.Timestamps, at.UnixMilli())
	}
	return s
}

// constant is a value that does not change.
func constant(v float64) func(time.Time) float64 { return func(time.Time) float64 { return v } }

// importInto imports series under a tenant of their own, which it returns,
// and removes them once the test is over.
func importInto(t *testing.T, base string, all ...series) string {
	t.Helper()
	tenant := fmt.Sprintf("alerts-%d", rand.N(1_000_000))
	var body bytes.Buffer
	for _, s := range all {
		s.Metric["tenant"] = tenant
		if err := json.NewEncoder(&body).Encode(s); err != nil {
			t.Fatal(err)
		}
	}
	post := func(path string, values url.Values, body *bytes.Buffer) {
		t.Helper()
		if body == nil {
			body = &bytes.Buffer{}
		}
		target := base + path
		if values != nil {
			target += "?" + values.Encode()
		}
		// Not the test's context, which ends before its cleanup removes
		// the series.
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, target, body)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode >= 300 {
			t.Fatalf("POST %s = %s", path, response.Status)
		}
	}
	post("/api/v1/import", nil, &body)
	t.Cleanup(func() {
		post("/api/v1/admin/tsdb/delete_series", url.Values{"match[]": {fmt.Sprintf(`{tenant=%q}`, tenant)}}, nil)
	})
	post("/internal/force_flush", nil, nil)
	return tenant
}

// evaluate runs an expression at a time, and returns the value of each of
// the tenant's series by the label key gives.
func evaluate(t *testing.T, base, expr string, at time.Time, tenant string, key func(map[string]string) string) map[string]float64 {
	t.Helper()
	values := url.Values{"query": {expr}, "time": {strconv.FormatInt(at.Unix(), 10)}}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/api/v1/query?"+values.Encode(), http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	var result struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  [2]any            `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil || result.Status != "success" {
		t.Fatalf("%s: %v %s", expr, err, result.Error)
	}
	got := map[string]float64{}
	for _, r := range result.Data.Result {
		if r.Metric["tenant"] != tenant {
			continue
		}
		for _, label := range []string{"cluster", "env"} {
			if r.Metric[label] == "" {
				t.Errorf("%s gives a series without %s: %v", expr, label, r.Metric)
			}
		}
		text, _ := r.Value[1].(string)
		value, err := strconv.ParseFloat(text, 64)
		if err != nil {
			t.Fatalf("%s: value %v", expr, r.Value)
		}
		got[key(r.Metric)] = value
	}
	return got
}

func destinationOf(m map[string]string) string { return m["destination"] }

func TestSnowflakeRulesAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	rules := map[string]Rule{}
	for _, rule := range load(t) {
		if rule.Group == "snowflake-destinations" {
			rules[rule.Alert] = rule
		}
	}
	now := time.Now().Truncate(time.Second)
	sink := func(name, instance, destination, table string) map[string]string {
		m := map[string]string{"__name__": name, "job": "changeport-sink", "cluster": "c1", "env": "test", "instance": instance}
		if destination != "" {
			m["destination"] = destination
		}
		if table != "" {
			m["table"] = table
		}
		return m
	}
	caughtUp := func(instance, destination, table string, from, to, last time.Duration) series {
		return scraped(sink("changeport_sink_caught_up_timestamp_seconds", instance, destination, table), now, from, to,
			constant(float64(now.Add(-last).Unix())))
	}
	stopped := func(instance, destination, table string, value float64) series {
		return scraped(sink("changeport_sink_table_stopped", instance, destination, table), now, 10*time.Minute, 0, constant(value))
	}
	pace := func(destination string, seconds float64) series {
		return scraped(sink("changeport_sink_interval_seconds", "sink-b", destination, ""), now, 10*time.Minute, 0, constant(seconds))
	}
	// made is when a destination was made, as the provisioner tells.
	made := func(destination string, ago time.Duration) series {
		return scraped(map[string]string{
			"__name__": "changeport_destination_created_timestamp_seconds", "destination": destination, "job": "provisioner", "cluster": "c1", "env": "test",
		}, now, 10*time.Minute, 0, constant(float64(now.Add(-ago).Unix())))
	}
	// waiting is what the agent measured of a table's topic for its
	// destination: the messages that wait, and how long ago it measured them.
	waiting := func(destination, table string, messages float64, ago time.Duration) []series {
		topic := "shop." + table
		reads := func(name string) map[string]string {
			return map[string]string{
				"__name__": name, "job": "kafka-agent", "cluster": "c1", "env": "test",
				"consumer_group": "changeport.sink." + destination, "topic": topic,
			}
		}
		lands := sink("changeport_sink_table_topic", "sink-b", destination, table)
		lands["topic"] = topic
		return []series{
			scraped(lands, now, 10*time.Minute, 0, constant(1)),
			scraped(reads("changeport_consumergroup_lag_messages"), now, 10*time.Minute, 0, constant(messages)),
			scraped(reads("changeport_consumergroup_lag_measured_timestamp_seconds"), now, 10*time.Minute, 0,
				constant(float64(now.Add(-ago).Unix()))),
		}
	}
	threshold := func(alert string, value float64) series {
		return scraped(map[string]string{"__name__": "changeport_alert_threshold", "alert": alert, "job": "provisioner", "cluster": "c1", "env": "test"},
			now, 10*time.Minute, 0, constant(value))
	}
	all := []series{
		threshold("SnowflakeTableBehind", 1800), threshold("SnowflakeTableStopped", 1),
		// warehouse catches up every 15 minutes. Its sink restarted 20
		// minutes ago: the old pod, sink-a, last saw orders catch up an
		// hour ago, and the new one, sink-b, has not caught it up since.
		pace("warehouse", 900),
		caughtUp("sink-a", "warehouse", "public.orders", time.Hour, 20*time.Minute, time.Hour),
		stopped("sink-b", "warehouse", "public.orders", 0),
		// lines caught up a minute ago.
		caughtUp("sink-b", "warehouse", "public.lines", 10*time.Minute, 0, time.Minute),
		stopped("sink-b", "warehouse", "public.lines", 0),
		// items and notes stopped, items long ago: neither counts as behind.
		caughtUp("sink-b", "warehouse", "public.items", 10*time.Minute, 0, 5*time.Hour),
		stopped("sink-b", "warehouse", "public.items", 1),
		stopped("sink-b", "warehouse", "public.notes", 1),
		// archive, no longer landed, last caught up two days ago: the sink
		// dropped its series.
		caughtUp("sink-a", "warehouse", "public.archive", 50*time.Hour, 48*time.Hour, 48*time.Hour),
		// lake catches up once a day, last 12 hours ago: in time.
		pace("lake", 86400),
		caughtUp("sink-b", "lake", "public.orders", 10*time.Minute, 0, 12*time.Hour),
		stopped("sink-b", "lake", "public.orders", 0),
		// mart catches up every minute, but its orders has not for three
		// hours: past what the operators allow, too.
		pace("mart", 60),
		caughtUp("sink-b", "mart", "public.orders", 10*time.Minute, 0, 3*time.Hour),
		stopped("sink-b", "mart", "public.orders", 0),
		// mart's catch-ups have failed on something transient for 40
		// minutes, past its minute and 30; warehouse's for 20, within its 15
		// minutes and 30; lake's for 2 hours, within its day.
		scraped(sink("changeport_sink_failing_since_timestamp_seconds", "sink-b", "mart", "public.orders"), now, 10*time.Minute, 0,
			constant(float64(now.Add(-40*time.Minute).Unix()))),
		scraped(sink("changeport_sink_failing_since_timestamp_seconds", "sink-b", "warehouse", "public.lines"), now, 10*time.Minute, 0,
			constant(float64(now.Add(-20*time.Minute).Unix()))),
		scraped(sink("changeport_sink_failing_since_timestamp_seconds", "sink-b", "lake", "public.orders"), now, 10*time.Minute, 0,
			constant(float64(now.Add(-2*time.Hour).Unix()))),
		// fresh catches up every 15 minutes, and its first catch-up of
		// orders, begun 2 hours ago, has yet to end.
		pace("fresh", 900),
		scraped(sink("changeport_sink_landing_since_timestamp_seconds", "sink-b", "fresh", "public.orders"), now, 10*time.Minute, 0,
			constant(float64(now.Add(-2*time.Hour).Unix()))),
		stopped("sink-b", "fresh", "public.orders", 0),
		// The sink restarted twice in its pod, sink-b, and once into it from
		// sink-a, in the last hour.
		scraped(sink("process_start_time_seconds", "sink-a", "", ""), now, 70*time.Minute, 50*time.Minute,
			constant(float64(now.Add(-2*time.Hour).Unix()))),
		scraped(sink("process_start_time_seconds", "sink-b", "", ""), now, 49*time.Minute, 0, func(at time.Time) float64 {
			switch {
			case at.Before(now.Add(-30 * time.Minute)):
				return float64(now.Add(-49 * time.Minute).Unix())
			case at.Before(now.Add(-10 * time.Minute)):
				return float64(now.Add(-30 * time.Minute).Unix())
			}
			return float64(now.Add(-10 * time.Minute).Unix())
		}),
		// The provisioner says the sink should land, and no pod of it is up.
		scraped(map[string]string{"__name__": "changeport_destination_lands", "destination": "warehouse", "job": "provisioner", "cluster": "c1", "env": "test"},
			now, 30*time.Minute, 0, constant(1)),
	}
	// Each of these last caught up 5 hours ago, at a pace of 15 minutes.
	// Nothing waits for quiet; 40 messages wait for busy; and what waits for
	// blind was last measured 10 minutes ago, so its 0 tells nothing.
	for _, destination := range []string{"quiet", "busy", "blind"} {
		all = append(all, pace(destination, 900),
			caughtUp("sink-b", destination, "public.orders", 10*time.Minute, 0, 5*time.Hour),
			stopped("sink-b", destination, "public.orders", 0))
	}
	all = append(all, waiting("quiet", "public.orders", 0, 10*time.Second)...)
	all = append(all, waiting("busy", "public.orders", 40, 10*time.Second)...)
	all = append(all, waiting("blind", "public.orders", 0, 10*time.Minute)...)
	// renewed has never caught up, in 2 hours: that nothing waits is by the
	// position an earlier destination of its name left.
	all = append(all, pace("renewed", 900),
		scraped(sink("changeport_sink_landing_since_timestamp_seconds", "sink-b", "renewed", "public.orders"), now, 10*time.Minute, 0,
			constant(float64(now.Add(-2*time.Hour).Unix()))),
		stopped("sink-b", "renewed", "public.orders", 0))
	all = append(all, waiting("renewed", "public.orders", 0, 10*time.Second)...)
	// remade and reloading were deleted and made again under their names 2
	// hours and 10 minutes ago, and have not caught up since; the earlier
	// ones last did 2 days ago. remade's is late, at a pace of 15 minutes,
	// though its group's old position has nothing waiting; reloading's first
	// load is not.
	for destination, ago := range map[string]time.Duration{"remade": 2 * time.Hour, "reloading": 10 * time.Minute} {
		all = append(all, pace(destination, 900), made(destination, ago),
			caughtUp("sink-a", destination, "public.orders", 50*time.Hour, 48*time.Hour, 48*time.Hour),
			scraped(sink("changeport_sink_landing_since_timestamp_seconds", "sink-b", destination, "public.orders"), now, 10*time.Minute, 0,
				constant(float64(now.Add(-ago).Unix()))),
			stopped("sink-b", destination, "public.orders", 0))
	}
	all = append(all, waiting("remade", "public.orders", 0, 10*time.Second)...)
	all = append(all, waiting("reloading", "public.orders", 5_000, 10*time.Second)...)
	// quiet and busy were made long ago, before they last caught up.
	all = append(all, made("quiet", 72*time.Hour), made("busy", 72*time.Hour))
	tenant := importInto(t, base, all...)

	check := func(alert string, want map[string]float64, tolerance float64) {
		t.Helper()
		rule, ok := rules[alert]
		if !ok {
			t.Fatalf("no rule %s", alert)
		}
		var got map[string]float64
		// Imports take a moment to be searchable.
		for range 30 {
			if got = evaluate(t, base, rule.Expr, now, tenant, destinationOf); len(got) >= len(want) {
				break
			}
			time.Sleep(time.Second)
		}
		if len(got) != len(want) {
			t.Errorf("%s fires for %v, want %v", alert, got, want)
			return
		}
		for key, value := range want {
			if v, ok := got[key]; !ok || v < value-tolerance || v > value+tolerance {
				t.Errorf("%s fires for %v, want %v", alert, got, want)
			}
		}
	}
	// warehouse's orders an hour behind, past 15 minutes and 30; mart's three
	// hours. lake's 12 hours are within its day.
	// VictoriaMetrics evaluates a query of about now 30 seconds earlier
	// (-search.latencyOffset), so how far behind is up to a minute less.
	check("SnowflakeTableBehind", map[string]float64{
		"warehouse": 3600 - 30, "mart": 3*3600 - 30, "fresh": 2*3600 - 30,
		"busy": 5*3600 - 30, "blind": 5*3600 - 30, "renewed": 2*3600 - 30,
		"remade": 2*3600 - 30,
	}, 30)
	check("SnowflakeTableStopped", map[string]float64{"warehouse": 2}, 0)
	check("SnowflakeDestinationFarBehind", map[string]float64{"mart": 3*3600 - 30, "busy": 5*3600 - 30, "blind": 5*3600 - 30}, 30)
	check("SnowflakeSinkFailing", map[string]float64{"mart": 40*60 - 30}, 30)
	check("SnowflakeSinkRestarting", map[string]float64{"": 3}, 0)
	check("SnowflakeSinkDown", map[string]float64{"": 1}, 0)

	// With the customer's alerts off, they have no threshold, and never fire.
	// A sink rolled out once, from a pod that ran for hours, has not been
	// restarting.
	off := importInto(t, base, pace("warehouse", 900),
		caughtUp("sink-b", "warehouse", "public.orders", 10*time.Minute, 0, time.Hour),
		stopped("sink-b", "warehouse", "public.orders", 1), stopped("sink-b", "warehouse", "public.lines", 0),
		scraped(sink("process_start_time_seconds", "sink-a", "", ""), now, 3*time.Hour, 30*time.Minute, constant(float64(now.Add(-3*time.Hour).Unix()))),
		scraped(sink("process_start_time_seconds", "sink-b", "", ""), now, 29*time.Minute, 0, constant(float64(now.Add(-29*time.Minute).Unix()))))
	tableOf := func(m map[string]string) string { return m["table"] }
	for range 30 {
		if len(evaluate(t, base, "changeport_sink_table_stopped", now, off, tableOf)) == 2 {
			break
		}
		time.Sleep(time.Second)
	}
	for _, alert := range []string{"SnowflakeTableBehind", "SnowflakeTableStopped", "SnowflakeSinkRestarting"} {
		if got := evaluate(t, base, rules[alert].Expr, now, off, destinationOf); len(got) != 0 {
			t.Errorf("%s fires for %v, want it off or quiet", alert, got)
		}
	}
}
