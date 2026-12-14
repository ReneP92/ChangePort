package controller

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/events"
)

func TestHangingTransactions(t *testing.T) {
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	open := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: 94, From: 2676}
	onSource := OpenTransaction{Topic: "app.public.orders", Partition: 0, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: 94, From: 262598}
	committed := map[int64]CoordinatorState{38007: {
		TransactionalID: "changeport.connect-app-x1y2z3-0", ProducerID: 38007, Epoch: 1363, State: "CompleteCommit", Timeout: time.Minute,
	}}
	movedOn := map[int64]CoordinatorState{38007: {ProducerID: 38007, Epoch: 1364, State: "Empty", Timeout: time.Minute}}
	cases := []struct {
		name         string
		open         OpenTransaction
		coordinators map[int64]CoordinatorState
		since        time.Time
		want         *Marker
		// unresolved is a hanging transaction left for an operator.
		unresolved bool
		// transactionVersion1 is a cluster that has not finalized
		// transaction version 2.
		transactionVersion1 bool
	}{
		{
			// Transaction version 2 bumps the epoch as a transaction ends,
			// so the coordinator's next epoch ended this one: the marker
			// carries its outcome, as the coordinator would have written it.
			name: "the coordinator committed it", open: open, coordinators: committed, since: now.Add(-3 * time.Minute),
			want: &Marker{Transaction: open, TransactionalID: "changeport.connect-app-x1y2z3-0", Commit: true, Epoch: 1363, CoordinatorEpoch: 94, TransactionVersion: 2},
		},
		{
			name: "the coordinator committed it, on a source's topic", open: onSource, coordinators: committed, since: now.Add(-3 * time.Minute),
			want: &Marker{Transaction: onSource, TransactionalID: "changeport.connect-app-x1y2z3-0", Commit: true, Epoch: 1363, CoordinatorEpoch: 94, TransactionVersion: 2},
		},
		{
			name: "the coordinator aborted it", open: onSource, since: now.Add(-3 * time.Minute),
			coordinators: map[int64]CoordinatorState{38007: {ProducerID: 38007, Epoch: 1363, State: "CompleteAbort", Timeout: time.Minute}},
			want:         &Marker{Transaction: onSource, Commit: false, Epoch: 1363, CoordinatorEpoch: 94, TransactionVersion: 2},
		},
		{
			// Within its timeout and the minute the coordinator takes to
			// abort a transaction that outlasts it, the partition's marker
			// may be on its way.
			name: "open no longer than it may be", open: open, coordinators: committed, since: now.Add(-2 * time.Minute),
		},
		{
			name: "the coordinator still ends it", open: open, since: now.Add(-time.Hour),
			coordinators: map[int64]CoordinatorState{38007: {
				ProducerID: 38007, Epoch: 1362, State: "PrepareCommit", Timeout: time.Minute,
				Partitions: map[string][]int32{"changeport.connect.offsets": {11}},
			}},
		},
		{
			// The producer went on, as when the worker started and fenced
			// the task's older instances: how this transaction ended is
			// unknown. On Kafka Connect's own topics, aborting it at worst
			// makes the task write its records again, as
			// kafka-transactions.sh abort does.
			name: "the coordinator moved on", open: open, coordinators: movedOn, since: now.Add(-3 * time.Minute),
			want: &Marker{Transaction: open, Commit: false, Epoch: 1362, CoordinatorEpoch: 94},
		},
		{
			// On a source's topic, aborting a transaction the coordinator
			// committed would drop records whose offsets the offsets topic
			// keeps: the source would skip them.
			name: "the coordinator moved on, on a source's topic", open: onSource, coordinators: movedOn, since: now.Add(-3 * time.Minute),
			unresolved: true,
		},
		{
			// Without transaction version 2, a coordinator bumps the epoch
			// only to fence, so its state at the next epoch may be of a
			// later transaction.
			name: "transaction version 1", open: open, coordinators: committed, since: now.Add(-3 * time.Minute), transactionVersion1: true,
			want: &Marker{Transaction: open, TransactionalID: "changeport.connect-app-x1y2z3-0", Commit: false, Epoch: 1362, CoordinatorEpoch: 94},
		},
		{
			name: "transaction version 1, on a source's topic", open: onSource, coordinators: committed, since: now.Add(-3 * time.Minute), transactionVersion1: true,
			unresolved: true,
		},
		{
			// A notification aborted for good could be the one that says a
			// table's snapshot completed.
			name: "the coordinator moved on, on a source's notifications", coordinators: movedOn, since: now.Add(-3 * time.Minute),
			open:       OpenTransaction{Topic: "changeport.cdc.notifications.app", Partition: 0, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: 94, From: 40},
			unresolved: true,
		},
		{
			// Transaction version 1 keeps the epoch, so the coordinator's
			// state at the same epoch may be of a later transaction.
			name: "the same epoch", open: open, since: now.Add(-3 * time.Minute),
			coordinators: map[int64]CoordinatorState{38007: {ProducerID: 38007, Epoch: 1362, State: "CompleteCommit", Timeout: time.Minute}},
			want:         &Marker{Transaction: open, Commit: false, Epoch: 1362, CoordinatorEpoch: 94},
		},
		{
			// A producer no coordinator lists may have a coordinator that
			// did not answer, or none: without a timeout, any transaction
			// may last the brokers' maximum, and after that an operator
			// looks.
			name: "an unknown producer within the maximum", open: open, since: now.Add(-15 * time.Minute),
		},
		{
			name: "an unknown producer past the maximum", open: open, since: now.Add(-17 * time.Minute),
			unresolved: true,
		},
		{
			// A partition no coordinator wrote a marker to yet says -1,
			// which brokers refuse; kafka-transactions.sh sends 0.
			name: "no coordinator epoch", since: now.Add(-3 * time.Minute), coordinators: movedOn,
			open: OpenTransaction{Topic: "changeport.cdc.heartbeat.app", Partition: 0, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: -1, From: 5},
			want: &Marker{Transaction: OpenTransaction{Topic: "changeport.cdc.heartbeat.app", Partition: 0, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: -1, From: 5}, Epoch: 1362},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			since := map[openKey]time.Time{c.open.key(): c.since}
			version := int16(2)
			if c.transactionVersion1 {
				version = 1
			}
			read := OpenTransactions{Open: []OpenTransaction{c.open}, Coordinators: c.coordinators, TransactionVersion: version}
			got, unresolved := hangingTransactions(read, since, now)
			switch {
			case c.want == nil && len(got) != 0:
				t.Errorf("ends %+v, want none", got)
			case c.want != nil && (len(got) != 1 || got[0] != *c.want):
				t.Errorf("ends %+v, want %+v", got, *c.want)
			}
			if c.unresolved != (len(unresolved) == 1 && unresolved[0] == c.open) || len(unresolved) > 1 {
				t.Errorf("leaves %+v to an operator, want %v", unresolved, c.unresolved)
			}
		})
	}

	// A transaction first seen open now has not been seen open for long.
	read := OpenTransactions{Open: []OpenTransaction{open}, Coordinators: committed, TransactionVersion: 2}
	if got, _ := hangingTransactions(read, map[openKey]time.Time{}, now); len(got) != 0 {
		t.Errorf("ends %+v of a transaction never seen open before", got)
	}
}

// Kafka Connect starts once its offsets topic's transaction ends, and
// fences the task's producer, after which its coordinator no longer says
// how the transaction ended: the transaction's other partitions end first.
func TestHangingTransactionsEndConnectsTopicsLast(t *testing.T) {
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	offsets := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 38007, Epoch: 1362, From: 2676}
	events := OpenTransaction{Topic: "app.public.events", Partition: 0, ProducerID: 38007, Epoch: 1362, From: 262598}
	notifications := OpenTransaction{Topic: "changeport.cdc.notifications.app", Partition: 0, ProducerID: 38007, Epoch: 1362, From: 40}
	open := []OpenTransaction{offsets, notifications, events}
	committed := map[int64]CoordinatorState{38007: {ProducerID: 38007, Epoch: 1363, State: "CompleteCommit", Timeout: time.Minute}}
	got, _ := hangingTransactions(OpenTransactions{Open: open, Coordinators: committed, TransactionVersion: 2}, seenOpen(nil, open, now.Add(-3*time.Minute)), now)
	var topics []string
	for _, m := range got {
		topics = append(topics, m.Transaction.Topic)
	}
	if want := []string{"app.public.events", "changeport.cdc.notifications.app", "changeport.connect.offsets"}; !slices.Equal(topics, want) {
		t.Errorf("ends %v in turn, want %v", topics, want)
	}
}

// A transaction seen open is remembered from when it was first seen open
// from its offset, and forgotten once it is no longer open.
func TestSeenOpen(t *testing.T) {
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	first := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 1, From: 10}
	second := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 1, From: 12}
	since := seenOpen(nil, []OpenTransaction{first}, now)
	since = seenOpen(since, []OpenTransaction{first}, now.Add(time.Minute))
	if since[first.key()] != now {
		t.Errorf("first seen open %v, want %v", since[first.key()], now)
	}
	since = seenOpen(since, []OpenTransaction{second}, now.Add(2*time.Minute))
	if _, ok := since[first.key()]; ok || since[second.key()] != now.Add(2*time.Minute) || len(since) != 1 {
		t.Errorf("seen open = %v, want only the transaction from offset 12, since now", since)
	}
}

type fakeTransactions struct {
	read    OpenTransactions
	readErr error
	endErr  error
	reads   int
	ends    int
	ended   []Marker
}

func (f *fakeTransactions) Read(context.Context, string) (OpenTransactions, error) {
	f.reads++
	return f.read, f.readErr
}

func (f *fakeTransactions) End(_ context.Context, _ string, marker Marker) (bool, error) {
	f.ends++
	if f.endErr != nil {
		return false, f.endErr
	}
	f.ended = append(f.ended, marker)
	return true, nil
}

func newTransactionsReconciler(t *testing.T, transactions *fakeTransactions, now *time.Time, objects ...client.Object) (*TransactionsReconciler, *recordedEvents) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	recorded := &recordedEvents{}
	return &TransactionsReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(), Transactions: transactions,
		Events: recorded, Interval: 30 * time.Second, Now: func() time.Time { return *now },
	}, recorded
}

var connectOfTenant = ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "customer-tx", Name: "changeport-connect"}}

func TestTransactionsReconcilerEndsHangingTransactions(t *testing.T) {
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	hanging := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 38007, Epoch: 1362, CoordinatorEpoch: 94, From: 2676}
	transactions := &fakeTransactions{
		read: OpenTransactions{
			Open: []OpenTransaction{hanging},
			Coordinators: map[int64]CoordinatorState{38007: {
				TransactionalID: "changeport.connect-app-x1y2z3-0", ProducerID: 38007, Epoch: 1363, State: "CompleteCommit", Timeout: time.Minute,
			}},
			TransactionVersion: 2,
		},
	}
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-tx", Name: "app"}}
	r, recorded := newTransactionsReconciler(t, transactions, &now, source)

	result, err := r.Reconcile(t.Context(), connectOfTenant)
	if err != nil || result.RequeueAfter != 30*time.Second {
		t.Fatalf("Reconcile() = %v, %v; want a look again in 30s", result, err)
	}
	if len(transactions.ended) != 0 {
		t.Fatalf("ended %+v of a transaction just seen open", transactions.ended)
	}
	if got := testutil.ToFloat64(transactionsChecked.WithLabelValues("tx")); got != float64(now.Unix()) {
		t.Errorf("checked at %v, want %v", got, now.Unix())
	}

	now = now.Add(3 * time.Minute)
	if _, err := r.Reconcile(t.Context(), connectOfTenant); err != nil {
		t.Fatal(err)
	}
	if len(transactions.ended) != 1 || !transactions.ended[0].Commit || transactions.ended[0].Transaction != hanging {
		t.Fatalf("ended %+v, want the transaction committed", transactions.ended)
	}
	if got := testutil.ToFloat64(transactionsEnded.WithLabelValues("tx")); got != 1 {
		t.Errorf("counted %v transactions ended, want 1", got)
	}
	if got := testutil.ToFloat64(transactionsHanging.WithLabelValues("tx")); got != 0 {
		t.Errorf("counted %v transactions hanging, want 0", got)
	}
	want := "A transaction of the connector of Postgres source app hung on partition 11 of changeport.connect.offsets from offset 2676, " +
		"as the partition never got the marker that ends it; Changeport committed it, as its coordinator had."
	if len(recorded.events) != 1 || recorded.events[0].Kind != events.TransactionEnded || recorded.events[0].Tenant != "tx" ||
		recorded.events[0].Topic != "changeport.connect.offsets" || recorded.events[0].Message != want {
		t.Errorf("recorded %+v, want one transaction.ended event saying %q", recorded.events, want)
	}

	// Once the customer has no sources, it has no Kafka Connect.
	r.Client = fake.NewClientBuilder().WithScheme(r.Client.Scheme()).Build()
	reads := transactions.reads
	if result, err := r.Reconcile(t.Context(), connectOfTenant); err != nil || result.RequeueAfter != 0 || transactions.reads != reads {
		t.Errorf("Reconcile() without sources = %v, %v, read %d times; want nothing read, and no look again", result, err, transactions.reads-reads)
	}
	if n := testutil.CollectAndCount(transactionsEnded); n != 0 {
		t.Errorf("%d series of ended transactions left, want none", n)
	}
	if r.since["customer-tx"] != nil {
		t.Errorf("remembers %v", r.since["customer-tx"])
	}
}

func TestTransactionsReconcilerCountsWhatItCannotEnd(t *testing.T) {
	defer transactionsHanging.Reset()
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	offsets := OpenTransaction{Topic: "changeport.connect.offsets", Partition: 11, ProducerID: 7, Epoch: 3, From: 2676}
	orders := OpenTransaction{Topic: "app.public.orders", Partition: 0, ProducerID: 7, Epoch: 3, From: 5}
	transactions := &fakeTransactions{
		read: OpenTransactions{
			Open:               []OpenTransaction{offsets, orders},
			Coordinators:       map[int64]CoordinatorState{7: {ProducerID: 7, Epoch: 4, State: "CompleteCommit", Timeout: time.Minute}},
			TransactionVersion: 2,
		},
		endErr: errors.New("NOT_LEADER_OR_FOLLOWER"),
	}
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-tx", Name: "app"}}
	r, recorded := newTransactionsReconciler(t, transactions, &now, source)
	if _, err := r.Reconcile(t.Context(), connectOfTenant); err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Minute)
	// The controller looks again at its interval, rather than backing off
	// for as long as controller-runtime's limiter would after errors.
	result, err := r.Reconcile(t.Context(), connectOfTenant)
	if err != nil || result.RequeueAfter != 30*time.Second {
		t.Errorf("Reconcile() = %v, %v; want a look again in 30s", result, err)
	}
	// With the source's topic left open, the offsets topic stays open too:
	// once it ends, the worker starts and fences the task's producer, after
	// which the coordinator no longer says how the transaction ended.
	if transactions.ends != 1 {
		t.Errorf("tried %d markers, want only the source topic's", transactions.ends)
	}
	if got := testutil.ToFloat64(transactionsHanging.WithLabelValues("tx")); got != 2 {
		t.Errorf("counted %v transactions hanging, want 2", got)
	}
	if len(recorded.events) != 0 {
		t.Errorf("recorded %+v", recorded.events)
	}

	// A cluster that does not answer keeps what was seen open.
	transactions.readErr = errors.New("no broker answered")
	if result, err := r.Reconcile(t.Context(), connectOfTenant); err != nil || result.RequeueAfter != 30*time.Second {
		t.Errorf("Reconcile() without the transactions = %v, %v; want a look again in 30s", result, err)
	}
	if len(r.since["customer-tx"]) != 2 {
		t.Errorf("remembers %v, want the open transactions", r.since["customer-tx"])
	}
}

// A hanging transaction the controller leaves to an operator counts as
// hanging, so that its alert pages.
func TestTransactionsReconcilerCountsWhatItLeaves(t *testing.T) {
	defer transactionsHanging.Reset()
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	transactions := &fakeTransactions{read: OpenTransactions{Open: []OpenTransaction{{Topic: "app.public.orders", Partition: 0, ProducerID: 7, Epoch: 3, From: 5}}}}
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-tx", Name: "app"}}
	r, _ := newTransactionsReconciler(t, transactions, &now, source)
	for _, after := range []time.Duration{0, 17 * time.Minute} {
		now = now.Add(after)
		if _, err := r.Reconcile(t.Context(), connectOfTenant); err != nil {
			t.Fatal(err)
		}
	}
	if transactions.ends != 0 {
		t.Errorf("tried %d markers, want none", transactions.ends)
	}
	if got := testutil.ToFloat64(transactionsHanging.WithLabelValues("tx")); got != 1 {
		t.Errorf("counted %v transactions hanging, want 1", got)
	}
}

// A controller that cannot read a customer's transactions from its first
// look on still dates its looks, so that KafkaConnectTransactionsUnchecked
// can fire.
func TestTransactionsReconcilerDatesItsFirstLook(t *testing.T) {
	defer transactionsChecked.Reset()
	now := time.Date(2026, 12, 14, 4, 0, 0, 0, time.UTC)
	transactions := &fakeTransactions{readErr: errors.New("get the certificate of user changeport-transactions: not found")}
	source := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: "customer-tx", Name: "app"}}
	r, _ := newTransactionsReconciler(t, transactions, &now, source)
	for _, after := range []time.Duration{0, 30 * time.Second} {
		now = now.Add(after)
		if _, err := r.Reconcile(t.Context(), connectOfTenant); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := testutil.ToFloat64(transactionsChecked.WithLabelValues("tx")), float64(now.Add(-30*time.Second).Unix()); got != want {
		t.Errorf("checked at %v, want the first look, %v", got, want)
	}
}
