package console

import (
	"encoding/json"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
)

func series(value float64, labels ...string) metrics.Series {
	s := metrics.Series{Labels: map[string]string{}, Points: []metrics.Point{{Time: time.Now(), Value: value}}}
	for i := 0; i+1 < len(labels); i += 2 {
		s.Labels[labels[i]] = labels[i+1]
	}
	return s
}

// described is a consumer group with a member for each client ID.
func described(name string, clientIDs ...string) ConsumerGroup {
	g := ConsumerGroup{Name: name, State: "Stable"}
	for _, id := range clientIDs {
		g.Members = append(g.Members, GroupMember{ClientID: id, Assigned: map[string]int{}})
	}
	return g
}

func TestTopologyShowsHowDataFlows(t *testing.T) {
	settings := []TopicSettings{{Name: "orders"}, {Name: "payments"}, {Name: "idle"}, {Name: "shop.public.orders"}, {Name: "__consumer_offsets"}}
	members := []ConsumerGroup{
		described("billing", "billing-1", "billing-2"),
		// Two members that share a client ID are two members.
		described("fresh", "fresh-1", "fresh-1"),
		described("empty"),
		described("changeport-registry-x", "apicurio"),
	}
	values := map[metrics.Query][]metrics.Series{
		metrics.BytesIn: {
			series(1000, "topic", "orders"),
			// Most of payments' traffic comes from a client without telemetry.
			series(5000, "topic", "payments"),
			// A source's topic, which no producer reports writing: the source.
			series(8000, "topic", "shop.public.orders"),
		},
		metrics.BytesOut: {series(900, "topic", "orders")},
		metrics.ProducerBytes: {
			series(950, "topic", "orders", "principal", "User:admin", "client_id", "checkout"),
			series(300, "topic", "payments", "principal", "User:admin", "client_id", "checkout"),
			// A topic that is gone since.
			series(10, "topic", "deleted", "principal", "User:admin", "client_id", "checkout"),
			// A custom source's program, as its user.
			series(200, "topic", "payments", "principal", "User:source-pay-api", "client_id", "pay-1"),
		},
		metrics.ConsumerBytes: {
			series(400, "topic", "orders", "principal", "User:admin", "client_id", "billing-1"),
			series(500, "topic", "orders", "principal", "User:admin", "client_id", "billing-2"),
			// Java consumers report a topic twice, once with dots replaced.
			series(500, "topic", "shop_public_orders", "principal", "User:admin", "client_id", "billing-2"),
		},
		metrics.LagSeconds: {
			series(5, "consumer_group", "billing", "topic", "orders"),
			series(240, "consumer_group", "billing", "topic", "payments"),
			series(1, "consumer_group", "changeport-registry-x", "topic", "orders"),
		},
		metrics.LagMessages: {
			series(10, "consumer_group", "billing", "topic", "orders"),
			series(300, "consumer_group", "billing", "topic", "payments"),
		},
		metrics.LagCapped: {series(1, "consumer_group", "billing", "topic", "payments")},
	}
	owners := map[string][]api.TopicSource{
		"shop.public.orders": {{Name: "shop", Kind: api.SourceKindPostgres}},
		"payments":           {{Name: "pay-api", Kind: api.SourceKindCustom}},
	}
	got := buildTopology(settings, members, owners, values)
	encoded, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want := `{
  "groups": [
    {
      "lagMessages": 310,
      "lagSeconds": 240,
      "members": 2,
      "name": "billing"
    },
    {
      "members": 2,
      "name": "fresh"
    }
  ],
  "pipelines": [],
  "producers": [
    {
      "bytesPerSecond": 1250,
      "clientId": "checkout",
      "id": "User:admin/checkout",
      "principal": "User:admin"
    },
    {
      "bytesPerSecond": 200,
      "clientId": "pay-1",
      "id": "User:source-pay-api/pay-1",
      "principal": "User:source-pay-api",
      "source": "pay-api"
    }
  ],
  "reads": [
    {
      "bytesPerSecond": 900,
      "capped": false,
      "group": "billing",
      "lagMessages": 10,
      "lagSeconds": 5,
      "topic": "orders"
    },
    {
      "capped": true,
      "group": "billing",
      "lagMessages": 300,
      "lagSeconds": 240,
      "topic": "payments"
    }
  ],
  "topics": [
    {
      "bytesInPerSecond": 0,
      "bytesOutPerSecond": 0,
      "name": "idle",
      "unreportedBytesInPerSecond": 0
    },
    {
      "bytesInPerSecond": 1000,
      "bytesOutPerSecond": 900,
      "name": "orders",
      "unreportedBytesInPerSecond": 0
    },
    {
      "bytesInPerSecond": 5000,
      "bytesOutPerSecond": 0,
      "name": "payments",
      "unreportedBytesInPerSecond": 4500
    },
    {
      "bytesInPerSecond": 8000,
      "bytesOutPerSecond": 0,
      "name": "shop.public.orders",
      "source": "shop",
      "unreportedBytesInPerSecond": 0
    }
  ],
  "writes": [
    {
      "bytesPerSecond": 950,
      "producer": "User:admin/checkout",
      "topic": "orders"
    },
    {
      "bytesPerSecond": 300,
      "producer": "User:admin/checkout",
      "topic": "payments"
    },
    {
      "bytesPerSecond": 200,
      "producer": "User:source-pay-api/pay-1",
      "topic": "payments"
    }
  ]
}`
	if string(encoded) != want {
		t.Errorf("buildTopology() =\n%s\nwant\n%s", encoded, want)
	}
}

func TestPipelinesFollowTablesIntoTheWarehouse(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	created := metav1.NewTime(now.Add(-24 * time.Hour))
	tables := []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "customers"}}
	shop := v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "shop"},
		Spec:       v1alpha1.PostgresSourceSpec{Tables: tables},
		Status: v1alpha1.PostgresSourceStatus{
			Phase: v1alpha1.PhaseStreaming,
			Tables: []v1alpha1.TableStatus{
				{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotDone},
				{Schema: "public", Name: "customers", Snapshot: v1alpha1.SnapshotRunning},
			},
			// It stopped reading its database, though it runs.
			Slot: &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(now.Add(-10 * time.Second)), BehindSince: &metav1.Time{Time: now.Add(-4 * time.Minute)}},
		},
	}
	// Reads its database, 5 seconds after its changes.
	hr := v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "hr"},
		Spec:       v1alpha1.PostgresSourceSpec{Tables: tables[:1]},
		Status: v1alpha1.PostgresSourceStatus{
			Phase: v1alpha1.PhaseStreaming, Slot: &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(now.Add(-10 * time.Second))},
		},
	}
	// A paused source's last report is stale, and it reads nothing.
	paused := v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "crm"},
		Spec:       v1alpha1.PostgresSourceSpec{Tables: tables[:1]},
		Status: v1alpha1.PostgresSourceStatus{
			Phase: v1alpha1.PhaseStopped, Slot: &v1alpha1.SlotStatus{CheckedAt: metav1.NewTime(now), BehindSince: &metav1.Time{Time: now.Add(-time.Hour)}},
		},
	}
	// A source that has read no change yet, which Debezium reports as -1.
	fresh := v1alpha1.PostgresSource{
		ObjectMeta: metav1.ObjectMeta{Name: "fresh"},
		Spec:       v1alpha1.PostgresSourceSpec{Tables: tables[1:]},
		Status:     v1alpha1.PostgresSourceStatus{Phase: v1alpha1.PhaseStreaming},
	}
	gone := v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Name: "gone", DeletionTimestamp: &created}, Spec: v1alpha1.PostgresSourceSpec{Tables: tables}}
	destination := func(name string, interval int32, state string, statuses ...v1alpha1.DestinationTableStatus) v1alpha1.SnowflakeDestination {
		return v1alpha1.SnowflakeDestination{
			ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: created},
			Spec:       v1alpha1.SnowflakeDestinationSpec{Source: "shop", Tables: tables, IntervalSeconds: interval, State: state},
			Status:     v1alpha1.SnowflakeDestinationStatus{Tables: statuses},
		}
	}
	lake := destination("lake", 60, "",
		v1alpha1.DestinationTableStatus{Schema: "public", Name: "orders", State: v1alpha1.TableMerging, WarehouseTable: "ORDERS"},
		v1alpha1.DestinationTableStatus{Schema: "public", Name: "customers", State: v1alpha1.TableStopped, WarehouseTable: "CUSTOMERS", Message: "A column changed type."})
	// Paused, and far behind: it says it is paused, not behind.
	archive := destination("archive", 900, v1alpha1.StateStopped)
	// Delivers orders only, to another schema.
	reports := destination("reports", 3600, "", v1alpha1.DestinationTableStatus{Schema: "public", Name: "orders", State: v1alpha1.TableMerging, WarehouseTable: "ORDERS"})
	reports.Spec.Tables = tables[:1]
	// Loading orders for two hours without catching up once.
	late := destination("late", 60, "", v1alpha1.DestinationTableStatus{Schema: "public", Name: "orders", State: v1alpha1.TableLoading})
	late.Spec.Tables = tables[:1]

	thresholds := v1alpha1.DefaultAlertSettings
	thresholds.DestinationBehind.Seconds = 1800
	ago := func(d time.Duration) float64 { return float64(now.Add(-d).Unix()) }
	got := buildPipelines(pipelineInputs{
		sources:      []v1alpha1.PostgresSource{shop, paused, fresh, gone, hr},
		destinations: []v1alpha1.SnowflakeDestination{lake, archive, reports, late},
		delivery: deliveryInputs{thresholds: thresholds, now: now, values: map[metrics.Query][]metrics.Series{
			metrics.LagMessages: {
				series(0, "consumer_group", "changeport.sink.lake", "topic", "shop.public.orders"),
				series(40, "consumer_group", "changeport.sink.reports", "topic", "shop.public.orders"),
			},
			metrics.LagMeasured: {
				series(ago(5*time.Second), "consumer_group", "changeport.sink.lake", "topic", "shop.public.orders"),
				series(ago(5*time.Second), "consumer_group", "changeport.sink.reports", "topic", "shop.public.orders"),
			},
			metrics.SinkCaughtUp: {
				series(ago(4*time.Second), "destination", "lake", "table", "public.orders"),
				series(ago(3*time.Hour), "destination", "lake", "table", "public.customers"),
				series(ago(3*time.Hour), "destination", "archive", "table", "public.orders"),
				// Past its pace of an hour and 30 minutes more.
				series(ago(91*time.Minute), "destination", "reports", "table", "public.orders"),
			},
			metrics.SinkLandingSince: {series(ago(2*time.Hour), "destination", "late", "table", "public.orders")},
		}},
		values: map[metrics.Query][]metrics.Series{
			metrics.MessagesIn:   {series(12, "topic", "shop.public.orders"), series(3, "topic", "crm.public.orders")},
			metrics.BytesIn:      {series(4800, "topic", "shop.public.orders")},
			metrics.SourceBehind: {series(700, "source", "shop"), series(5, "source", "crm"), series(5, "source", "hr"), series(-0.001, "source", "fresh")},
		},
		merged: map[string]mergedRate{"lake/public.orders": {rows: 10, bytes: 4000}},
		now:    now,
	})
	encoded, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want := `[
  {
    "bytesPerSecond": 0,
    "changesPerSecond": 3,
    "schema": "public",
    "snapshot": "Pending",
    "source": "crm",
    "sourceBehind": false,
    "sourceState": "Stopped",
    "table": "orders",
    "topic": "crm.public.orders",
    "warehouseTables": []
  },
  {
    "bytesPerSecond": 0,
    "changesPerSecond": 0,
    "schema": "public",
    "snapshot": "Pending",
    "source": "fresh",
    "sourceBehind": false,
    "sourceState": "Streaming",
    "table": "customers",
    "topic": "fresh.public.customers",
    "warehouseTables": []
  },
  {
    "bytesPerSecond": 0,
    "changesPerSecond": 0,
    "schema": "public",
    "snapshot": "Pending",
    "source": "hr",
    "sourceBehind": false,
    "sourceBehindSeconds": 5,
    "sourceState": "Streaming",
    "table": "orders",
    "topic": "hr.public.orders",
    "warehouseTables": []
  },
  {
    "bytesPerSecond": 0,
    "changesPerSecond": 0,
    "schema": "public",
    "snapshot": "Running",
    "source": "shop",
    "sourceBehind": true,
    "sourceBehindSeconds": 240,
    "sourceState": "Streaming",
    "table": "customers",
    "topic": "shop.public.customers",
    "warehouseTables": [
      {
        "bytesPerSecond": 0,
        "destination": "lake",
        "intervalSeconds": 60,
        "message": "A column changed type.",
        "name": "CUSTOMERS",
        "paused": false,
        "rowsPerSecond": 0,
        "state": "Stopped"
      },
      {
        "bytesPerSecond": 0,
        "destination": "archive",
        "intervalSeconds": 900,
        "name": "CUSTOMERS",
        "paused": true,
        "rowsPerSecond": 0,
        "state": "Pending"
      }
    ]
  },
  {
    "bytesPerSecond": 4800,
    "changesPerSecond": 12,
    "schema": "public",
    "snapshot": "Done",
    "source": "shop",
    "sourceBehind": true,
    "sourceBehindSeconds": 240,
    "sourceState": "Streaming",
    "table": "orders",
    "topic": "shop.public.orders",
    "warehouseTables": [
      {
        "bytesPerSecond": 4000,
        "delivery": {
          "caughtUpAt": "2026-12-05T11:59:56Z",
          "sourceBehindSince": "2026-12-05T11:56:00Z",
          "state": "SourceBehind",
          "waiting": 0
        },
        "destination": "lake",
        "intervalSeconds": 60,
        "name": "ORDERS",
        "paused": false,
        "rowsPerSecond": 10,
        "state": "Merging"
      },
      {
        "bytesPerSecond": 0,
        "destination": "archive",
        "intervalSeconds": 900,
        "name": "ORDERS",
        "paused": true,
        "rowsPerSecond": 0,
        "state": "Pending"
      },
      {
        "bytesPerSecond": 0,
        "delivery": {
          "caughtUpAt": "2026-12-05T10:29:00Z",
          "sourceBehindSince": "2026-12-05T11:56:00Z",
          "state": "Late",
          "waiting": 40
        },
        "destination": "reports",
        "intervalSeconds": 3600,
        "name": "ORDERS",
        "paused": false,
        "rowsPerSecond": 0,
        "state": "Merging"
      },
      {
        "bytesPerSecond": 0,
        "delivery": {
          "landingSince": "2026-12-05T10:00:00Z",
          "sourceBehindSince": "2026-12-05T11:56:00Z",
          "state": "Late"
        },
        "destination": "late",
        "intervalSeconds": 60,
        "name": "ORDERS",
        "paused": false,
        "rowsPerSecond": 0,
        "state": "Loading"
      }
    ]
  }
]`
	if string(encoded) != want {
		t.Errorf("buildPipelines() =\n%s\nwant\n%s", encoded, want)
	}
}

// TestTheTopologyFollowsPipelines: the topology's pipelines come from the
// customer's sources and destinations, with each destination's rates over
// two of its paces, and whether its tables have everything.
func TestTheTopologyFollowsPipelines(t *testing.T) {
	f := newFixture(t)
	app := f.sources.addApp("public.orders", "public.customers")
	app.Status.Slot = &v1alpha1.SlotStatus{CheckedAt: metav1.Now()}
	app.Status.Tables = []v1alpha1.TableStatus{
		{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotDone, Copied: true},
		{Schema: "public", Name: "customers", Snapshot: v1alpha1.SnapshotDone, Copied: true},
	}
	f.destinations.addWarehouse("public.orders")
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body, _ := get(t, f.handler, "/api/customer/topology", member)
	if status != 200 {
		t.Fatalf("GET = %d %s", status, body)
	}
	got := decode[api.Topology](t, body).Pipelines
	if len(got) != 2 || got[0].Table != "customers" || len(got[0].WarehouseTables) != 0 || got[1].Topic != "app.public.orders" || len(got[1].WarehouseTables) != 1 {
		t.Fatalf("the pipelines %+v", got)
	}
	orders := got[1].WarehouseTables[0]
	if orders.Destination != "warehouse" || orders.Name != "ORDERS" || orders.IntervalSeconds != 900 ||
		orders.RowsPerSecond != 2 || orders.BytesPerSecond != 800 || orders.Delivery == nil || orders.Delivery.State != api.TableDeliveryStateWaiting {
		t.Errorf("the warehouse table of orders %+v", orders)
	}
}

// The rates of a destination that keeps a slow pace while it streams are of
// the last minutes, not of its pace.
func TestTheWindowOfADestinationsRates(t *testing.T) {
	for _, c := range []struct {
		mode     string
		interval int32
		want     time.Duration
	}{
		{v1alpha1.ModeBatch, 300, 15 * time.Minute},
		{v1alpha1.ModeBatch, 86400, 48 * time.Hour},
		{v1alpha1.ModeStreaming, 86400, 15 * time.Minute},
	} {
		if got := mergeWindow(&v1alpha1.SnowflakeDestination{Spec: v1alpha1.SnowflakeDestinationSpec{Mode: c.mode, IntervalSeconds: c.interval}}); got != c.want {
			t.Errorf("%s every %d s: %v, want %v", c.mode, c.interval, got, c.want)
		}
	}
}
