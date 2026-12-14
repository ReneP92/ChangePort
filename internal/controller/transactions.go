package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/events"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// OpenTransaction is a transaction open on a partition, as the partition's
// leader describes its producer.
type OpenTransaction struct {
	Topic      string
	Partition  int32
	ProducerID int64
	Epoch      int16
	// CoordinatorEpoch is the epoch of the coordinator that last wrote the
	// producer a marker on the partition, or -1.
	CoordinatorEpoch int32
	// From is the offset of the transaction's first message.
	From int64
}

// openKey is a transaction open on a partition from an offset.
type openKey struct {
	topic      string
	partition  int32
	producerID int64
	from       int64
}

func (t OpenTransaction) key() openKey {
	return openKey{t.Topic, t.Partition, t.ProducerID, t.From}
}

// CoordinatorState is what a transactional producer's coordinator has of
// its latest transaction.
type CoordinatorState struct {
	TransactionalID string
	ProducerID      int64
	Epoch           int16
	// State is Empty, Ongoing, PrepareCommit, PrepareAbort, CompleteCommit,
	// CompleteAbort, Dead or PrepareEpochFence.
	State   string
	Timeout time.Duration
	// Partitions are those it still writes markers to: those of a
	// transaction that is open or ending.
	Partitions map[string][]int32
}

// OpenTransactions is what a look at a customer's cluster found.
type OpenTransactions struct {
	// Open are the transactions open on the topics Kafka Connect writes.
	Open []OpenTransaction
	// Coordinators are the states of their producers' coordinators, by
	// producer ID; a producer no coordinator lists has none.
	Coordinators map[int64]CoordinatorState
	// TransactionVersion is the cluster's finalized transaction.version.
	TransactionVersion int16
}

// Marker ends a hanging transaction on its partition.
type Marker struct {
	Transaction     OpenTransaction
	TransactionalID string
	Commit          bool
	Epoch           int16
	// CoordinatorEpoch is fenced by brokers below the last one that wrote
	// the producer a marker on the partition.
	CoordinatorEpoch int32
	// TransactionVersion is 2 for a marker of the epoch a coordinator of
	// transaction version 2 bumped to as the transaction ended, else 0.
	TransactionVersion int8
}

// coordinatorAbortMargin is how long past its timeout a transaction may
// still be open: the coordinator looks for transactions that outlasted
// theirs every 10 seconds, then writes the markers that abort them.
const coordinatorAbortMargin = time.Minute

// seenOpen returns since with the transactions open now, each since it was
// first seen open from its offset; it forgets those no longer open.
func seenOpen(since map[openKey]time.Time, open []OpenTransaction, now time.Time) map[openKey]time.Time {
	seen := make(map[openKey]time.Time, len(open))
	for _, t := range open {
		first, ok := since[t.key()]
		if !ok {
			first = now
		}
		seen[t.key()] = first
	}
	return seen
}

// hangingTransactions returns the markers that end the hanging
// transactions among those open, and the hanging transactions it leaves to
// an operator. A transaction hangs when it has been seen open on its
// partition from the same offset for longer than it may last, and its
// coordinator does not write markers to the partition: Kafka never ends it
// by itself (KIP-664), and read_committed consumers of the partition read
// nothing past it. It measures with since rather than the producer's
// timestamps, which are its clock.
//
// A marker carries the transaction's outcome when the coordinator still
// has it: with transaction version 2, a coordinator bumps the producer's
// epoch as a transaction ends, so the state it has at the next epoch is how
// this one ended, and the partition gets the marker the coordinator would
// have written it. Only Kafka Connect's tasks write these topics, with
// Kafka 4's clients, which use version 2 once the cluster has finalized it.
// Otherwise the outcome is unknown: on Kafka Connect's own topics and the
// sources' heartbeats, the marker aborts the transaction, as
// kafka-transactions.sh abort does, which at worst makes the task write its
// records again. On a source's topic, aborting a transaction its
// coordinator committed would drop records whose offsets the offsets topic
// keeps, so the source would skip them, and on its notifications, the one
// that says a table's snapshot completed; and a producer no coordinator
// lists may have a coordinator that did not answer. An operator ends those.
//
// Kafka Connect's own topics come last: once its offsets topic's
// transaction ends, the worker starts and fences the task's producer, after
// which the coordinator no longer has how the transaction ended.
func hangingTransactions(read OpenTransactions, since map[openKey]time.Time, now time.Time) ([]Marker, []OpenTransaction) {
	var markers []Marker
	var unresolved []OpenTransaction
	for _, t := range read.Open {
		seen, ok := since[t.key()]
		if !ok {
			continue
		}
		coordinator, known := read.Coordinators[t.ProducerID]
		lasts := maxTransaction
		if known && coordinator.Timeout > 0 {
			lasts = min(coordinator.Timeout, maxTransaction)
		}
		if now.Sub(seen) <= lasts+coordinatorAbortMargin {
			continue
		}
		if known && containsPartition(coordinator.Partitions, t.Topic, t.Partition) {
			continue
		}
		marker := Marker{Transaction: t, TransactionalID: coordinator.TransactionalID, Epoch: t.Epoch, CoordinatorEpoch: max(t.CoordinatorEpoch, 0)}
		switch {
		case known && read.TransactionVersion >= 2 && coordinator.ProducerID == t.ProducerID && coordinator.Epoch == t.Epoch+1 &&
			(coordinator.State == "CompleteCommit" || coordinator.State == "CompleteAbort"):
			marker.Commit = coordinator.State == "CompleteCommit"
			marker.Epoch = coordinator.Epoch
			marker.TransactionVersion = 2
		case !known || !abortable(t.Topic):
			unresolved = append(unresolved, t)
			continue
		}
		markers = append(markers, marker)
	}
	slices.SortStableFunc(markers, func(a, b Marker) int {
		return cmp.Or(
			cmp.Compare(boolInt(connectTopic(a.Transaction.Topic)), boolInt(connectTopic(b.Transaction.Topic))),
			strings.Compare(a.Transaction.Topic, b.Transaction.Topic),
			cmp.Compare(a.Transaction.Partition, b.Transaction.Partition),
		)
	})
	return markers, unresolved
}

func connectTopic(topic string) bool { return strings.HasPrefix(topic, connectTopics) }

// abortable reports whether a transaction of unknown outcome on topic may
// be aborted: one of Kafka Connect's own, or a source's heartbeats.
func abortable(topic string) bool {
	return connectTopic(topic) || strings.HasPrefix(topic, heartbeatTopics)
}

// heartbeatTopics prefixes the sources' heartbeats, of which each is as
// good as the next.
const heartbeatTopics = "changeport.cdc.heartbeat."

// connectTopics prefixes Kafka Connect's own topics, of its connectors'
// configurations, offsets and status.
const connectTopics = "changeport.connect."

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func containsPartition(partitions map[string][]int32, topic string, partition int32) bool {
	for _, p := range partitions[topic] {
		if p == partition {
			return true
		}
	}
	return false
}

// maxTransaction is the brokers' transaction.max.timeout.ms, which
// Changeport leaves at Kafka's default: no transaction lasts longer.
const maxTransaction = 15 * time.Minute

// Transactions reads the transactions open on the topics Kafka Connect
// writes in a customer's cluster, and ends those that hang.
type Transactions interface {
	// Read returns the transactions open on the partitions of the topics
	// Kafka Connect writes in the cluster in namespace, their producers'
	// coordinators' states, and the cluster's transaction version. It
	// fails unless every broker it knows answers.
	Read(ctx context.Context, namespace string) (OpenTransactions, error)
	// End writes marker to its partition, and reports whether it did:
	// only while the same transaction is still open there.
	End(ctx context.Context, namespace string, marker Marker) (bool, error)
}

// The metrics of the hanging transactions on Kafka Connect's topics, by
// tenant, which the alerts of deploy/base/alerting/rules watch
// (docs/metrics-labels.md).
var (
	transactionsHanging = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_transactions_hanging",
		Help: "The hanging transactions on the topics a customer's Kafka Connect writes that the transactions controller found and could not end, or leaves to an operator, at its last look.",
	}, []string{"tenant"})
	transactionsEnded = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "changeport_transactions_ended_total",
		Help: "The hanging transactions on the topics a customer's Kafka Connect writes that the transactions controller ended.",
	}, []string{"tenant"})
	transactionsChecked = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "changeport_transactions_checked_timestamp_seconds",
		Help: "When the transactions controller last read the transactions open on the topics a customer's Kafka Connect writes, in seconds since the epoch.",
	}, []string{"tenant"})
)

func init() {
	metrics.Registry.MustRegister(transactionsHanging, transactionsEnded, transactionsChecked)
}

// TransactionsReconciler ends the hanging transactions on the topics
// Kafka Connect writes in the clusters of customers with Postgres sources
// (docs/cdc.md, Hanging transactions). A broker that restarts while a
// transaction ends can come back without the markers of some of its
// partitions, while the coordinator has the transaction ended: Kafka
// Connect then waits for ever to read its offsets topic before it starts
// any connector, and read_committed consumers of a source's topic read
// nothing past it. It looks at each customer's every Interval, as
// changeport-transactions, keyed by the customer's KafkaConnect.
type TransactionsReconciler struct {
	Client       client.Client
	Transactions Transactions
	// Events, when set, records each transaction ended for the timeline.
	Events   EventRecorder
	Interval time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time

	mu sync.Mutex
	// since is, by namespace, when each transaction open there was first
	// seen open from its offset.
	since map[string]map[openKey]time.Time
	// looked are the namespaces looked at since the controller started.
	looked map[string]bool
}

// SetupWithManager registers the reconciler, which looks at a customer's
// transactions while it has Postgres sources.
func (r *TransactionsReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("transactions").
		// A source's status changes often, and each look connects anew:
		// only sources created, deleted or changed start one early.
		Watches(&v1alpha1.PostgresSource{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, source client.Object) []ctrl.Request {
			return []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: source.GetNamespace(), Name: provisioning.ConnectCluster}}}
		}), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

// Reconcile implements reconcile.Reconciler.
func (r *TransactionsReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	tenant := strings.TrimPrefix(req.Namespace, provisioning.NamespacePrefix)
	var sources v1alpha1.PostgresSourceList
	if err := r.Client.List(ctx, &sources, client.InNamespace(req.Namespace), client.Limit(1)); err != nil {
		return ctrl.Result{}, err
	}
	if len(sources.Items) == 0 {
		r.forget(req.Namespace)
		transactionsHanging.DeleteLabelValues(tenant)
		transactionsEnded.DeleteLabelValues(tenant)
		transactionsChecked.DeleteLabelValues(tenant)
		return ctrl.Result{}, nil
	}
	// Errors wait for the next look rather than controller-runtime's
	// backoff, which grows to minutes while a hanging transaction blocks
	// the customer's sources; KafkaConnectTransactionsUnchecked alerts on
	// looks that keep failing.
	logger := log.FromContext(ctx)
	now := r.now()
	r.firstLook(req.Namespace, tenant, now)
	read, err := r.Transactions.Read(ctx, req.Namespace)
	if err != nil {
		logger.Error(err, "cannot read the transactions", "customer", tenant)
		return ctrl.Result{RequeueAfter: r.Interval}, nil
	}
	transactionsChecked.WithLabelValues(tenant).Set(float64(now.Unix()))
	markers, unresolved := hangingTransactions(read, r.seen(req.Namespace, read.Open, now), now)
	for _, t := range unresolved {
		logger.Info("a hanging transaction needs an operator", "topic", t.Topic, "partition", t.Partition,
			"producerID", t.ProducerID, "epoch", t.Epoch, "from", t.From)
	}
	hanging := len(unresolved)
	otherFailed := false
	for _, marker := range markers {
		// Kafka Connect's own topics come last; ending them while another
		// partition of the transaction stays open lets the worker fence
		// the producer, after which that partition's outcome is unknown.
		if otherFailed && connectTopic(marker.Transaction.Topic) {
			hanging++
			continue
		}
		ended, err := r.Transactions.End(ctx, req.Namespace, marker)
		if err != nil {
			logger.Error(err, "cannot end a hanging transaction", "customer", tenant, "topic", marker.Transaction.Topic, "partition", marker.Transaction.Partition)
			hanging++
			otherFailed = otherFailed || !connectTopic(marker.Transaction.Topic)
			continue
		}
		if !ended {
			continue
		}
		transactionsEnded.WithLabelValues(tenant).Inc()
		logger.Info("ended a hanging transaction", "topic", marker.Transaction.Topic, "partition", marker.Transaction.Partition,
			"producerID", marker.Transaction.ProducerID, "epoch", marker.Transaction.Epoch, "from", marker.Transaction.From,
			"transactionalID", marker.TransactionalID, "commit", marker.Commit)
		if r.Events != nil {
			r.Events.Record(endedEvent(tenant, marker, now))
		}
	}
	transactionsHanging.WithLabelValues(tenant).Set(float64(hanging))
	return ctrl.Result{RequeueAfter: r.Interval}, nil
}

// endedEvent is the timeline's event of a hanging transaction ended.
func endedEvent(tenant string, marker Marker, at time.Time) events.Event {
	t := marker.Transaction
	by := fmt.Sprintf("producer %d", t.ProducerID)
	if source, ok := cdc.SourceOfTransactionalID(marker.TransactionalID); ok {
		by = "the connector of Postgres source " + source
	} else if marker.TransactionalID != "" {
		by = "Kafka Connect's producer " + marker.TransactionalID
	}
	outcome := "aborted it, as how it ended is unknown"
	if marker.TransactionVersion == 2 && marker.Commit {
		outcome = "committed it, as its coordinator had"
	} else if marker.TransactionVersion == 2 {
		outcome = "aborted it, as its coordinator had"
	}
	return events.Event{
		ID: events.NewID(), Time: at, Tenant: tenant, Kind: events.TransactionEnded, Topic: t.Topic, Source: "provisioner",
		Message: fmt.Sprintf("A transaction of %s hung on partition %d of %s from offset %d, as the partition never got the marker that ends it; Changeport %s.",
			by, t.Partition, t.Topic, t.From, outcome),
	}
}

func (r *TransactionsReconciler) seen(namespace string, open []OpenTransaction, now time.Time) map[openKey]time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.since == nil {
		r.since = map[string]map[openKey]time.Time{}
	}
	r.since[namespace] = seenOpen(r.since[namespace], open, now)
	return r.since[namespace]
}

// firstLook dates the controller's first look at a customer, as its last
// successful one until one succeeds: else a controller that never reads a
// customer's transactions would leave no series for its alert.
func (r *TransactionsReconciler) firstLook(namespace, tenant string, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.looked == nil {
		r.looked = map[string]bool{}
	}
	if !r.looked[namespace] {
		r.looked[namespace] = true
		transactionsChecked.WithLabelValues(tenant).Set(float64(now.Unix()))
	}
}

func (r *TransactionsReconciler) forget(namespace string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.since, namespace)
	delete(r.looked, namespace)
}

func (r *TransactionsReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// KafkaTransactions is the Transactions of customers' clusters: it
// connects to the internal mTLS listener as changeport-transactions, which
// may describe the producers of the topics Kafka Connect writes and write
// transaction markers.
type KafkaTransactions struct {
	Client client.Client
	// Bootstrap locates a customer's cluster; nil uses its address inside
	// the Kubernetes cluster.
	Bootstrap func(spec provisioning.Spec) string
}

var _ Transactions = (*KafkaTransactions)(nil)

// Read implements Transactions. The user may describe only the topics
// Kafka Connect writes, so the cluster's metadata lists only those.
func (k *KafkaTransactions) Read(ctx context.Context, namespace string) (OpenTransactions, error) {
	var read OpenTransactions
	kafka, err := k.kafka(ctx, namespace)
	if err != nil {
		return read, err
	}
	defer kafka.Close()
	if read.TransactionVersion, err = transactionVersion(ctx, kafka); err != nil {
		return read, err
	}
	admin := kadm.NewClient(kafka)
	metadata, err := admin.Metadata(ctx)
	if err != nil {
		return read, fmt.Errorf("list the topics: %w", err)
	}
	partitions := kadm.TopicsSet{}
	for _, topic := range metadata.Topics.Sorted() {
		if topic.Err != nil {
			return read, fmt.Errorf("list the partitions of %s: %w", topic.Topic, topic.Err)
		}
		if !topic.IsInternal {
			partitions.Add(topic.Topic, topic.Partitions.Numbers()...)
		}
	}
	if read.Open, err = openTransactions(ctx, admin, partitions); err != nil || len(read.Open) == 0 {
		return read, err
	}
	producerIDs := make([]int64, 0, len(read.Open))
	for _, t := range read.Open {
		producerIDs = append(producerIDs, t.ProducerID)
	}
	listed, err := admin.ListTransactions(ctx, producerIDs, nil)
	if err != nil {
		return read, fmt.Errorf("list the transactions of the producers %v: %w", producerIDs, err)
	}
	read.Coordinators = map[int64]CoordinatorState{}
	if len(listed) == 0 {
		return read, nil
	}
	described, err := admin.DescribeTransactions(ctx, listed.TransactionalIDs()...)
	if err != nil {
		return read, fmt.Errorf("describe the transactions %v: %w", listed.TransactionalIDs(), err)
	}
	for _, d := range described.Sorted() {
		if errors.Is(d.Err, kerr.TransactionalIDNotFound) {
			continue
		}
		if d.Err != nil {
			return read, fmt.Errorf("describe transaction %s: %w", d.TxnID, d.Err)
		}
		state := CoordinatorState{
			TransactionalID: d.TxnID, ProducerID: d.ProducerID, Epoch: d.ProducerEpoch, State: d.State,
			Timeout: time.Duration(d.TimeoutMillis) * time.Millisecond, Partitions: map[string][]int32{},
		}
		d.Topics.EachPartitions(func(topic string, partitions []int32) {
			state.Partitions[topic] = partitions
		})
		read.Coordinators[d.ProducerID] = state
	}
	return read, nil
}

// transactionVersion returns the cluster's finalized transaction.version,
// which a broker's ApiVersions response carries, or 0 when it is not
// finalized.
func transactionVersion(ctx context.Context, kafka *kgo.Client) (int16, error) {
	versions, err := kmsg.NewPtrApiVersionsRequest().RequestWith(ctx, kafka)
	if err == nil {
		err = kerr.ErrorForCode(versions.ErrorCode)
	}
	if err != nil {
		return 0, fmt.Errorf("read the cluster's features: %w", err)
	}
	for _, feature := range versions.FinalizedFeatures {
		if feature.Name == "transaction.version" {
			return feature.MaxVersionLevel, nil
		}
	}
	return 0, nil
}

// openTransactions describes the producers of partitions, and returns the
// transactions open on them; it fails unless every partition's leader
// answers.
func openTransactions(ctx context.Context, admin *kadm.Client, partitions kadm.TopicsSet) ([]OpenTransaction, error) {
	if len(partitions) == 0 {
		return nil, nil
	}
	described, err := admin.DescribeProducers(ctx, partitions)
	if err != nil {
		return nil, fmt.Errorf("describe the producers: %w", err)
	}
	var open []OpenTransaction
	var errs []error
	described.EachPartition(func(p kadm.DescribedProducersPartition) {
		if p.Err != nil {
			errs = append(errs, fmt.Errorf("describe the producers of partition %d of %s: %w", p.Partition, p.Topic, p.Err))
			return
		}
		p.ActiveProducers.Each(func(d kadm.DescribedProducer) {
			if d.CurrentTxnStartOffset < 0 {
				return
			}
			open = append(open, OpenTransaction{
				Topic: d.Topic, Partition: d.Partition, ProducerID: d.ProducerID, Epoch: d.ProducerEpoch,
				CoordinatorEpoch: d.CoordinatorEpoch, From: d.CurrentTxnStartOffset,
			})
		})
	})
	return open, errors.Join(errs...)
}

// End implements Transactions. It describes the partition's producers
// again first, so that a transaction that ended meanwhile is left alone.
func (k *KafkaTransactions) End(ctx context.Context, namespace string, marker Marker) (bool, error) {
	kafka, err := k.kafka(ctx, namespace)
	if err != nil {
		return false, err
	}
	defer kafka.Close()
	t := marker.Transaction
	partition := kadm.TopicsSet{}
	partition.Add(t.Topic, t.Partition)
	open, err := openTransactions(ctx, kadm.NewClient(kafka), partition)
	if err != nil {
		return false, err
	}
	still := false
	for _, o := range open {
		still = still || o == t
	}
	if !still {
		return false, nil
	}
	request := kmsg.NewPtrWriteTxnMarkersRequest()
	m := kmsg.NewWriteTxnMarkersRequestMarker()
	m.ProducerID, m.ProducerEpoch, m.Committed = t.ProducerID, marker.Epoch, marker.Commit
	m.CoordinatorEpoch, m.TransactionVersion = marker.CoordinatorEpoch, marker.TransactionVersion
	topic := kmsg.NewWriteTxnMarkersRequestMarkerTopic()
	topic.Topic, topic.Partitions = t.Topic, []int32{t.Partition}
	m.Topics = append(m.Topics, topic)
	request.Markers = append(request.Markers, m)
	// Only the partition's leader takes its marker.
	for _, shard := range kafka.RequestSharded(ctx, request) {
		if shard.Err != nil {
			return false, fmt.Errorf("write the marker of partition %d of %s: %w", t.Partition, t.Topic, shard.Err)
		}
		for _, written := range shard.Resp.(*kmsg.WriteTxnMarkersResponse).Markers {
			for _, topic := range written.Topics {
				for _, p := range topic.Partitions {
					if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
						return false, fmt.Errorf("write the marker of partition %d of %s: %w", p.Partition, topic.Topic, err)
					}
				}
			}
		}
	}
	return true, nil
}

func (k *KafkaTransactions) kafka(ctx context.Context, namespace string) (*kgo.Client, error) {
	return internalKafka(ctx, k.Client, namespace, provisioning.TransactionsUser, k.Bootstrap, "changeport-transactions-controller")
}
