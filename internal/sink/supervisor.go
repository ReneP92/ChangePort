package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Supervisor runs an engine for each of a namespace's Snowflake destinations
// that lands, and stops it once the destination no longer does: it is
// stopped, deleted, refused, waiting for its source, or its checks fail.
type Supervisor struct {
	// Client reads the namespace's destinations, their sources and their
	// key Secrets; it needs no cache, so its Role names each Secret.
	Client    client.Client
	Namespace string
	// Run runs a destination's engine until ctx ends (Engine.Run).
	Run func(ctx context.Context, latest func() (Destination, time.Duration), wake <-chan struct{})
	// Resync is how often the destinations are read again.
	Resync time.Duration
	Logger *slog.Logger
	// Synced, if set, is told each time the destinations were read.
	Synced func()

	mu      sync.Mutex
	running map[string]*running
}

// running is a destination's running engine and the destination as the
// supervisor last read it.
type running struct {
	cancel      context.CancelFunc
	done        chan struct{}
	destination Destination
	interval    time.Duration
	// wake wakes the engine for its resyncs' work when what they wait for
	// changes, as signature says it.
	wake      chan struct{}
	signature string
}

// Start reads the destinations every Resync until ctx ends, then stops
// every engine and waits for them.
func (s *Supervisor) Start(ctx context.Context) error {
	defer s.stopAll()
	for {
		err := s.Sync(ctx)
		if err != nil && ctx.Err() == nil {
			s.Logger.Warn("could not read the destinations", "error", err.Error())
		}
		if err == nil && s.Synced != nil {
			s.Synced()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(s.Resync):
		}
	}
}

// Sync starts the engines of the destinations that land and stops the
// others'.
func (s *Supervisor) Sync(ctx context.Context) error {
	var destinations v1alpha1.SnowflakeDestinationList
	if err := s.Client.List(ctx, &destinations, client.InNamespace(s.Namespace)); err != nil {
		return err
	}
	var sources v1alpha1.PostgresSourceList
	if err := s.Client.List(ctx, &sources, client.InNamespace(s.Namespace)); err != nil {
		return err
	}
	landing := map[string]bool{}
	for i := range destinations.Items {
		d := &destinations.Items[i]
		destination, ok, err := s.destination(ctx, d, sources.Items)
		if err != nil {
			s.Logger.Warn("could not read a destination", "destination", d.Name, "error", err.Error())
			// Its engine keeps running as it was.
			landing[d.Name] = s.isRunning(d.Name)
			continue
		}
		if !ok {
			continue
		}
		landing[d.Name] = true
		s.start(ctx, destination, time.Duration(d.Spec.IntervalSeconds)*time.Second)
	}
	s.mu.Lock()
	var stopping []*running
	for name, r := range s.running {
		if !landing[name] {
			s.Logger.Info("the destination no longer lands; its engine stops", "destination", name)
			r.cancel()
			stopping = append(stopping, r)
			delete(s.running, name)
		}
	}
	s.mu.Unlock()
	for _, r := range stopping {
		<-r.done
	}
	return nil
}

// destination is a destination as its engine catches it up, or false if it
// does not land.
func (s *Supervisor) destination(ctx context.Context, d *v1alpha1.SnowflakeDestination, sources []v1alpha1.PostgresSource) (Destination, bool, error) {
	if !Lands(d) {
		return Destination{}, false, nil
	}
	i := slices.IndexFunc(sources, func(source v1alpha1.PostgresSource) bool { return source.Name == d.Spec.Source })
	if i < 0 {
		return Destination{}, false, nil
	}
	names, err := snowflake.NamesFor(d.Name, d.Spec.ID)
	if err != nil {
		return Destination{}, false, nil
	}
	var secret corev1.Secret
	err = s.Client.Get(ctx, client.ObjectKey{Namespace: d.Namespace, Name: v1alpha1.SnowflakeKeySecretPrefix + d.Name}, &secret)
	if apierrors.IsNotFound(err) {
		return Destination{}, false, nil
	}
	if err != nil {
		return Destination{}, false, err
	}
	key, err := snowflake.ParsePrivateKey(secret.Data[v1alpha1.SnowflakePrivateKeyKey])
	if err != nil {
		return Destination{}, false, fmt.Errorf("the key Secret %s: %w", secret.Name, err)
	}
	return Destination{
		Name: d.Name, Source: d.Spec.Source, Names: names,
		Account: snowflake.Account{
			Identifier: d.Spec.Account, User: names.User, Key: key,
			Role: names.Role, Warehouse: d.Spec.Warehouse, Database: d.Spec.Database, Schema: d.Spec.Schema,
		},
		Tables:   tablesOf(d, &sources[i]),
		Requests: s.requests(d),
	}, true, nil
}

// requests are a destination's resync requests, by table, from its
// annotation (docs/snowflake.md, Resyncing a table).
func (s *Supervisor) requests(d *v1alpha1.SnowflakeDestination) map[cdc.Table]string {
	value := d.Annotations[v1alpha1.ResyncRequestAnnotation]
	if value == "" {
		return nil
	}
	var byName map[string]string
	if err := json.Unmarshal([]byte(value), &byName); err != nil {
		s.Logger.Warn("a destination's resync requests are no JSON object of tables' requests", "destination", d.Name, "error", err.Error())
		return nil
	}
	requests := map[cdc.Table]string{}
	for _, t := range d.Spec.Tables {
		table := cdc.Table{Schema: t.Schema, Name: t.Name}
		if request := byName[table.String()]; request != "" {
			requests[table] = request
		}
	}
	return requests
}

// Lands reports whether a destination's engine should run: it runs, is not
// being deleted, has passed its checks, and is neither refused nor waiting
// for its source.
func Lands(d *v1alpha1.SnowflakeDestination) bool {
	if d.Spec.State == v1alpha1.StateStopped || !d.DeletionTimestamp.IsZero() || d.Status.PublicKey == "" {
		return false
	}
	checked := meta.FindStatusCondition(d.Status.Conditions, v1alpha1.ConditionChecked)
	ready := meta.FindStatusCondition(d.Status.Conditions, v1alpha1.ConditionReady)
	if checked == nil || checked.Status != metav1.ConditionTrue || ready == nil {
		return false
	}
	return ready.Reason != v1alpha1.DestinationReasonRefused && ready.Reason != v1alpha1.DestinationReasonWaitingForSource &&
		ready.Reason != v1alpha1.DestinationReasonNotChecked && ready.Reason != v1alpha1.DestinationReasonStopped
}

// tablesOf are the destination's tables that are not refused, each loading
// while its source copies its existing rows for the first time, and those
// refused as they missed changes, of which only a resync runs, each with
// the source's snapshot of it.
func tablesOf(d *v1alpha1.SnowflakeDestination, source *v1alpha1.PostgresSource) []DestinationTable {
	var tables []DestinationTable
	for _, t := range d.Status.Tables {
		copyOnly := t.State == v1alpha1.TableRefused && t.MissedChangesSince != nil
		if t.State == v1alpha1.TableRefused && !copyOnly || t.WarehouseTable == "" {
			continue
		}
		var scan Scan
		if i := slices.IndexFunc(source.Status.Tables, func(s v1alpha1.TableStatus) bool { return s.Schema == t.Schema && s.Name == t.Name }); i >= 0 {
			s := source.Status.Tables[i]
			scan = Scan{State: s.Snapshot, Resyncs: s.Resyncs, Message: s.Message}
		}
		// A copy for a resync is no first copy: the other destinations of
		// the source merge its rows as changes.
		snapshotting := (scan.State == v1alpha1.SnapshotPending || scan.State == v1alpha1.SnapshotRunning) && len(scan.Resyncs) == 0
		table := DestinationTable{
			Table: cdc.Table{Schema: t.Schema, Name: t.Name}, Warehouse: t.WarehouseTable,
			Snapshotting: snapshotting, CopyOnly: copyOnly, Scan: scan,
		}
		if copyOnly {
			table.MissedChangesSince = t.MissedChangesSince.Time
		}
		tables = append(tables, table)
	}
	return tables
}

// resyncSignature sums up what a destination's resyncs wait for: its
// requests, and its tables' scans, but not its own progress, so that its
// reports do not wake it.
func resyncSignature(d Destination) string {
	type table struct {
		Table   string
		Request string
		Scan    Scan
	}
	var tables []table
	for _, t := range d.Tables {
		tables = append(tables, table{t.Table.String(), d.Requests[t.Table], t.Scan})
	}
	signature, _ := json.Marshal(tables)
	return string(signature)
}

// start starts a destination's engine, or gives its running engine the
// destination as it is now.
func (s *Supervisor) start(ctx context.Context, d Destination, interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running == nil {
		s.running = map[string]*running{}
	}
	signature := resyncSignature(d)
	if r, ok := s.running[d.Name]; ok {
		r.destination, r.interval = d, interval
		if signature != r.signature {
			r.signature = signature
			select {
			case r.wake <- struct{}{}:
			default:
			}
		}
		return
	}
	engineCtx, cancel := context.WithCancel(ctx)
	r := &running{cancel: cancel, done: make(chan struct{}), destination: d, interval: interval, wake: make(chan struct{}, 1), signature: signature}
	s.running[d.Name] = r
	s.Logger.Info("the destination's engine starts", "destination", d.Name, "tables", len(d.Tables))
	go func() {
		defer close(r.done)
		s.Run(engineCtx, func() (Destination, time.Duration) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return r.destination, r.interval
		}, r.wake)
	}()
}

func (s *Supervisor) isRunning(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.running[name]
	return ok
}

// stopAll stops every engine and waits for them.
func (s *Supervisor) stopAll() {
	s.mu.Lock()
	all := s.running
	s.running = nil
	s.mu.Unlock()
	for _, r := range all {
		r.cancel()
	}
	for _, r := range all {
		<-r.done
	}
}
