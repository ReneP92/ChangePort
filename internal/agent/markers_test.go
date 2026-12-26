package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A partition written in transactions: committed messages at 0 and 2, each
// followed by its commit marker, then an aborted message at 4 and its abort
// marker at 5.
func transactionalPartition(t *testing.T) *kfake.Cluster {
	t.Helper()
	return partitionOf(t, kgo.TryCommit, kgo.TryCommit, kgo.TryAbort)
}

// partitionOf is a partition one producer wrote a message to in each of its
// transactions, which end as ends say.
func partitionOf(t *testing.T, ends ...kgo.TransactionEndTry) *kfake.Cluster {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "shop.public.orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.TransactionalID("connector"), kgo.DefaultProduceTopic("shop.public.orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	for _, end := range ends {
		if err := producer.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := producer.ProduceSync(t.Context(), kgo.StringRecord("change")).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := producer.EndTransaction(t.Context(), end); err != nil {
			t.Fatal(err)
		}
	}
	return cluster
}

func TestKafkaMarkers(t *testing.T) {
	cluster := transactionalPartition(t)
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	markers := KafkaMarkers{Client: client}
	for _, c := range []struct {
		from, end int64
		want      int64
	}{
		// A commit marker, the aborted message and its marker.
		{3, 6, 0},
		// The marker after the first message only.
		{1, 2, 0},
		// The second message.
		{2, 6, 1},
		// Both.
		{0, 6, 2},
	} {
		messages, err := markers.Messages(t.Context(), "shop.public.orders", 0, c.from, c.end)
		if err != nil {
			t.Fatal(err)
		}
		if messages != c.want {
			t.Errorf("messages from %d up to %d = %d, want %d", c.from, c.end, messages, c.want)
		}
	}
}

// A producer that aborts a transaction writes on in the next, as a connector
// does that restarts in the middle of one.
func TestKafkaMarkersAfterAnAbort(t *testing.T) {
	cluster := partitionOf(t, kgo.TryAbort, kgo.TryCommit, kgo.TryAbort, kgo.TryCommit)
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for from, want := range map[int64]int64{0: 2, 1: 2, 3: 1, 4: 1, 7: 0} {
		if messages, err := (KafkaMarkers{Client: client}).Messages(t.Context(), "shop.public.orders", 0, from, 8); err != nil || messages != want {
			t.Errorf("messages from %d up to 8 = %d, %v, want %d", from, messages, err, want)
		}
	}
}

// A short answer never hides lag: offsets the batches do not reach count as
// messages.
func TestMessagesOfNoBatches(t *testing.T) {
	if n := countMessages(nil, nil, 3, 7); n != 4 {
		t.Errorf("no batches cover 4 offsets, which count as %d messages", n)
	}
}

// A batch holds several messages, and a group may stop in the middle of one.
func TestMessagesOfABatchReadInPart(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.DefaultProduceTopic("orders"), kgo.ProducerLinger(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	records := make([]*kgo.Record, 5)
	for i := range records {
		records[i] = kgo.StringRecord("order")
	}
	if err := client.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if messages, err := (KafkaMarkers{Client: client}).Messages(t.Context(), "orders", 0, 2, 5); err != nil || messages != 3 {
		t.Errorf("messages from 2 up to 5 = %d, %v, want 3", messages, err)
	}
}

// messagesAt is a Markers that knows how many messages are left of topics,
// and every offset of the others for one.
type messagesAt map[string]int64

func (m messagesAt) Messages(_ context.Context, topic string, _ int32, from, end int64) (int64, error) {
	if n, ok := m[topic]; ok {
		return n, nil
	}
	return end - from, nil
}

// A group that stops short of a partition's end by its transactions'
// markers has read every message; one an offset short of a message has not.
func TestLagCollectorSkipsTheMarkersAtTheEnd(t *testing.T) {
	admin := newFakeLagAdmin()
	admin.groups = map[string]string{"warehouse": "consumer"}
	admin.committed = map[string]map[string]map[int32]int64{"warehouse": {"shop.public.orders": {0: 99}, "payments": {0: 499}}}
	admin.ends = map[string]map[int32]int64{"shop.public.orders": {0: 100}, "payments": {0: 500}}
	c := newTestLagCollector(admin)
	c.Markers = messagesAt{"shop.public.orders": 0}
	if err := c.Measure(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := `
# HELP changeport_consumergroup_lag_messages Messages the consumer group has not consumed yet, summed over the topic's partitions.
# TYPE changeport_consumergroup_lag_messages gauge
changeport_consumergroup_lag_messages{consumer_group="warehouse",topic="payments"} 1
changeport_consumergroup_lag_messages{consumer_group="warehouse",topic="shop.public.orders"} 0
`
	if err := testutil.CollectAndCompare(c, strings.NewReader(want), "changeport_consumergroup_lag_messages"); err != nil {
		t.Error(err)
	}
}

// Close to a partition's end, a group's lag is the messages it has yet to
// read rather than the offsets, of which its transactions' markers take one
// each.
func TestLagCollectorCountsMessagesNotMarkers(t *testing.T) {
	admin := newFakeLagAdmin()
	admin.groups = map[string]string{"warehouse": "consumer"}
	admin.committed = map[string]map[string]map[int32]int64{"warehouse": {"shop.public.orders": {0: 9_996}, "shop.public.lines": {0: 9_820}}}
	admin.ends = map[string]map[int32]int64{"shop.public.orders": {0: 10_000}, "shop.public.lines": {0: 10_000}}
	c := newTestLagCollector(admin)
	// Lines is too far behind to look at: were it, it would have 1 left.
	c.Markers = messagesAt{"shop.public.orders": 2, "shop.public.lines": 1}
	if err := c.Measure(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := `
# HELP changeport_consumergroup_lag_messages Messages the consumer group has not consumed yet, summed over the topic's partitions.
# TYPE changeport_consumergroup_lag_messages gauge
changeport_consumergroup_lag_messages{consumer_group="warehouse",topic="shop.public.lines"} 180
changeport_consumergroup_lag_messages{consumer_group="warehouse",topic="shop.public.orders"} 2
# HELP changeport_consumergroup_lag_seconds Age of the oldest message the consumer group has not consumed yet, the highest over the topic's partitions.
# TYPE changeport_consumergroup_lag_seconds gauge
changeport_consumergroup_lag_seconds{consumer_group="warehouse",topic="shop.public.lines"} 180
changeport_consumergroup_lag_seconds{consumer_group="warehouse",topic="shop.public.orders"} 4
`
	if err := testutil.CollectAndCompare(c, strings.NewReader(want), "changeport_consumergroup_lag_messages", "changeport_consumergroup_lag_seconds"); err != nil {
		t.Error(err)
	}
}
