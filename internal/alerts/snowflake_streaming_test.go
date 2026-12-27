package alerts

import (
	"maps"
	"os"
	"slices"
	"testing"
	"time"
)

// streamingStage is a customer's streaming destinations as the metrics store
// has them. The provisioner's series are up to date, and the sink's as each
// case says.
type streamingStage struct {
	now    time.Time
	series []series
}

// add has a series hold a value for the 10 minutes until a time ago.
func (s *streamingStage) add(job, name string, labels map[string]string, until time.Duration, value float64) {
	m := map[string]string{"__name__": name, "job": job, "cluster": "c1", "env": "test"}
	maps.Copy(m, labels)
	s.series = append(s.series, scraped(m, s.now, 10*time.Minute, until, constant(value)))
}

func (s *streamingStage) at(ago time.Duration) float64 { return float64(s.now.Add(-ago).Unix()) }

// streams has a destination stream its one table, orders, from its source.
func (s *streamingStage) streams(destination string) {
	s.batch(destination)
	s.add("changeport-provisioner", "changeport_destination_streaming", map[string]string{"destination": destination, "source": destination + "-db"}, 0, 1)
	s.follows(destination)
}

func (s *streamingStage) follows(destination string) {
	s.add("changeport-provisioner", "changeport_destination_table_streaming",
		map[string]string{"destination": destination, "table": "public.orders", "topic": destination + "-db.public.orders"}, 0, 1)
}

// batch is a destination that was made a day ago and lands orders.
func (s *streamingStage) batch(destination string) {
	s.add("changeport-provisioner", "changeport_destination_created_timestamp_seconds", map[string]string{"destination": destination}, 0, s.at(24*time.Hour))
}

// sink is what the destination's sink last said, until ago: when orders last
// caught up.
func (s *streamingStage) sink(destination string, caughtUp, until time.Duration) {
	table := map[string]string{"instance": "sink-a", "destination": destination, "table": "public.orders"}
	s.add("changeport-sink", "changeport_sink_caught_up_timestamp_seconds", table, until, s.at(caughtUp))
	s.add("changeport-sink", "changeport_sink_table_stopped", table, until, 0)
	s.add("changeport-sink", "changeport_sink_interval_seconds", map[string]string{"instance": "sink-a", "destination": destination}, until, 0)
	lands := maps.Clone(table)
	lands["topic"] = destination + "-db.public.orders"
	s.add("changeport-sink", "changeport_sink_table_topic", lands, until, 1)
}

// waits is what the agent measured 10 seconds ago.
func (s *streamingStage) waits(destination string, messages float64, oldest time.Duration) {
	group := map[string]string{"consumer_group": "changeport.sink." + destination, "topic": destination + "-db.public.orders"}
	s.add("kafka-agent", "changeport_consumergroup_lag_messages", group, 0, messages)
	s.add("kafka-agent", "changeport_consumergroup_lag_seconds", group, 0, oldest.Seconds())
	s.add("kafka-agent", "changeport_consumergroup_lag_measured_timestamp_seconds", group, 0, s.at(10*time.Second))
}

func (s *streamingStage) source(destination, phase string, behind, checked time.Duration) {
	source := map[string]string{"source": destination + "-db"}
	s.add("changeport-provisioner", "changeport_source_behind_seconds", source, 0, behind.Seconds())
	s.add("changeport-provisioner", "changeport_source_slot_checked_timestamp_seconds", source, 0, s.at(checked))
	for _, p := range []string{"Snapshotting", "Streaming", "Stopped", "Failed"} {
		value := 0.0
		if p == phase {
			value = 1
		}
		s.add("changeport-provisioner", "changeport_source_phase", map[string]string{"source": destination + "-db", "phase": p}, 0, value)
	}
}

// VictoriaMetrics evaluates a query of about now 30 seconds earlier, so an
// age counted from a time is up to a minute less than staged, and one that a
// series holds is as staged.
func TestStreamBehindRuleAgainstVictoriaMetrics(t *testing.T) {
	base := os.Getenv("CHANGEPORT_VICTORIA_METRICS_URL")
	if base == "" {
		t.Skip("CHANGEPORT_VICTORIA_METRICS_URL is not set")
	}
	rules := map[string]Rule{}
	for _, rule := range load(t) {
		rules[rule.Alert] = rule
	}
	const soon = 5 * time.Second
	s := &streamingStage{now: time.Now().Truncate(time.Second)}
	healthy := func(destination string) {
		s.streams(destination)
		s.source(destination, "Streaming", 0, soon)
	}

	healthy("late")
	s.sink("late", soon, 0)
	s.waits("late", 40, 90*time.Second)
	healthy("landing")
	s.sink("landing", soon, 0)
	s.waits("landing", 40, 40*time.Second)
	healthy("sinkless")
	s.sink("sinkless", 2*time.Minute, 2*time.Minute)
	s.waits("sinkless", 40, 90*time.Second)
	healthy("unmeasured")
	s.sink("unmeasured", 150*time.Second, 0)
	healthy("quiet")
	s.sink("quiet", time.Hour, 0)
	s.waits("quiet", 0, 0)
	// The lag's age is the lesser: the higher counts.
	healthy("slow")
	s.sink("slow", 5*time.Minute, 0)
	s.waits("slow", 40, 10*time.Second)

	for destination, source := range map[string]struct {
		phase           string
		behind, checked time.Duration
	}{
		"unread":      {"Streaming", 90 * time.Second, soon},
		"unreachable": {"Streaming", 0, 150 * time.Second},
		"copying":     {"Snapshotting", 90 * time.Second, soon},
		"failed":      {"Failed", 90 * time.Second, soon},
		"stopped":     {"Stopped", 90 * time.Second, 150 * time.Second},
		"reading":     {"Streaming", 0, 45 * time.Second},
	} {
		s.streams(destination)
		s.sink(destination, soon, 0)
		s.waits(destination, 0, 0)
		s.source(destination, source.phase, source.behind, source.checked)
	}

	// The destination's only table stopped or is being copied, so nothing
	// says that it should follow its source; nor does a source far behind.
	s.batch("waiting")
	s.add("changeport-provisioner", "changeport_destination_streaming", map[string]string{"destination": "waiting", "source": "waiting-db"}, 0, 1)
	s.sink("waiting", 2*time.Hour, 0)
	s.waits("waiting", 40, 2*time.Hour)
	s.source("waiting", "Streaming", 2*time.Hour, soon)
	s.batch("batched")
	s.sink("batched", 2*time.Hour, 0)
	s.waits("batched", 40, 2*time.Hour)
	s.source("batched", "Streaming", 2*time.Hour, soon)

	// Far enough behind for SnowflakeTableBehind too, were it in batch.
	healthy("stuck")
	s.sink("stuck", 2*time.Hour, 0)
	s.waits("stuck", 40, 2*time.Hour)
	// It has never caught up, and an earlier destination of its name last
	// did two days ago.
	healthy("remade")
	s.sink("remade", 48*time.Hour, 0)
	s.waits("remade", 40, 2*time.Hour)
	s.add("changeport-sink", "changeport_sink_landing_since_timestamp_seconds",
		map[string]string{"instance": "sink-a", "destination": "remade", "table": "public.orders"}, 0, s.at(2*time.Hour))

	// Topics of a custom source, which has no database to be behind.
	s.batch("custom")
	s.add("changeport-provisioner", "changeport_destination_streaming", map[string]string{"destination": "custom"}, 0, 1)
	s.follows("custom")
	s.sink("custom", soon, 0)
	s.waits("custom", 40, 90*time.Second)

	thresholds := &streamingStage{now: s.now}
	thresholds.add("changeport-provisioner", "changeport_alert_threshold", map[string]string{"alert": "SnowflakeStreamBehind"}, 0, 60)
	thresholds.add("changeport-provisioner", "changeport_alert_threshold", map[string]string{"alert": "SnowflakeTableBehind"}, 0, 1800)
	reasonOf := func(m map[string]string) string { return m["destination"] + " " + m["reason"] }
	imported := func(all ...series) string {
		t.Helper()
		tenant := importInto(t, base, all...)
		for range 30 {
			if len(evaluate(t, base, "changeport_destination_created_timestamp_seconds", s.now, tenant, destinationOf)) == 17 &&
				len(evaluate(t, base, "changeport_consumergroup_lag_seconds", s.now, tenant, func(m map[string]string) string { return m["topic"] })) == 16 {
				break
			}
			time.Sleep(time.Second)
		}
		return tenant
	}
	tenant := imported(append(slices.Clone(s.series), thresholds.series...)...)
	check := func(alert string, key func(map[string]string) string, want map[string][2]float64) {
		t.Helper()
		got := evaluate(t, base, rules[alert].Expr, s.now, tenant, key)
		if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
			t.Errorf("%s fires for %v, want %v", alert, got, want)
		}
		for name, value := range got {
			if between, ok := want[name]; ok && (value < between[0] || value > between[1]) {
				t.Errorf("%s fires for %s at %v seconds, want from %v to %v", alert, name, value, between[0], between[1])
			}
		}
	}
	check("SnowflakeStreamBehind", reasonOf, map[string][2]float64{
		"late destination": {90, 90}, "sinkless destination": {90, 120}, "unmeasured destination": {90, 150},
		"slow destination": {240, 300}, "stuck destination": {7200, 7200}, "custom destination": {90, 90},
		"unread source": {65, 95}, "unreachable source": {90, 150}, "copying source": {65, 95}, "failed source": {65, 95},
	})
	check("SnowflakeTableBehind", destinationOf, map[string][2]float64{"batched": {7140, 7200}, "remade": {7140, 7200}})

	tenant = imported(s.series...)
	check("SnowflakeStreamBehind", reasonOf, nil)
}
