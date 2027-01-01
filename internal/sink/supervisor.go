package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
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
	// unreachable is why each source's password could last not be read.
	unreachable map[string]string
}

// running is a destination's running engine and the destination as the
// supervisor last read it.
type running struct {
	cancel      context.CancelFunc
	done        chan struct{}
	destination Destination
	interval    time.Duration
	// wake wakes the engine for its resyncs' work when what they wait for
	// changes, as signature says it, and for its next catch-up when the pace
	// or the mode does; and a streaming one for its stopped tables when the
	// destination's Attention does.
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
	var customSources v1alpha1.CustomSourceList
	if err := s.Client.List(ctx, &customSources, client.InNamespace(s.Namespace)); err != nil {
		return err
	}
	landing := map[string]bool{}
	for i := range destinations.Items {
		d := &destinations.Items[i]
		destination, ok, err := s.destination(ctx, d, sources.Items, customSources.Items)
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
func (s *Supervisor) destination(ctx context.Context, d *v1alpha1.SnowflakeDestination, sources []v1alpha1.PostgresSource, customSources []v1alpha1.CustomSource) (Destination, bool, error) {
	if !d.Lands() {
		return Destination{}, false, nil
	}
	var tables []DestinationTable
	var postgres *SourceDatabase
	if d.Custom() {
		i := slices.IndexFunc(customSources, func(source v1alpha1.CustomSource) bool { return source.Name == d.Spec.CustomSource })
		if i < 0 {
			return Destination{}, false, nil
		}
		tables = topicsOf(d, &customSources[i])
	} else {
		i := slices.IndexFunc(sources, func(source v1alpha1.PostgresSource) bool { return source.Name == d.Spec.Source })
		if i < 0 {
			return Destination{}, false, nil
		}
		tables = tablesOf(d, &sources[i])
		postgres = s.sourceDatabase(ctx, &sources[i])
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
		Name: d.Name, Source: d.SourceName(), Custom: d.Custom(), Names: names,
		Account: snowflake.Account{
			Identifier: d.Spec.Account, User: names.User, Key: key,
			Role: names.Role, Warehouse: d.Spec.Warehouse, Database: d.Spec.Database, Schema: d.Spec.Schema,
		},
		Tables:        tables,
		Requests:      s.requests(d, v1alpha1.ResyncRequestAnnotation),
		CheckRequests: s.requests(d, v1alpha1.RowCheckRequestAnnotation),
		Postgres:      postgres,
		Streaming:     d.Streaming(),
		Attention:     attention(d),
	}, true, nil
}

// attention is what a destination's Attention is, by its last checks: they
// run again once it changed, and when an admin asks.
func attention(d *v1alpha1.SnowflakeDestination) string {
	if d.Status.Checks == nil {
		return ""
	}
	return fmt.Sprintf("%d %s", d.Status.Checks.Generation, d.Status.Checks.RequestedAt)
}

// sourceDatabase is how the row checks reach a source's database, or why they
// cannot: the sink lands the source's changes all the same.
func (s *Supervisor) sourceDatabase(ctx context.Context, source *v1alpha1.PostgresSource) *SourceDatabase {
	names, err := cdc.NamesFor(source.Name, source.Spec.ID)
	if err != nil {
		return &SourceDatabase{Problem: reasonNoPassword}
	}
	var secret corev1.Secret
	var connection cdc.Connection
	if err = s.Client.Get(ctx, client.ObjectKey{Namespace: source.Namespace, Name: provisioning.ConnectSourcesSecret}, &secret); err == nil {
		connection, err = cdc.SourceConnection(source.Spec.Connection, names, secret.Data[source.Name])
	}
	if err != nil {
		if s.unreachable[source.Name] != err.Error() {
			s.Logger.Warn("a source's password could not be read, so its tables' rows are not checked", "source", source.Name, "error", err.Error())
		}
		if s.unreachable == nil {
			s.unreachable = map[string]string{}
		}
		s.unreachable[source.Name] = err.Error()
		return &SourceDatabase{Problem: reasonNoPassword}
	}
	delete(s.unreachable, source.Name)
	return &SourceDatabase{
		Connection: connection, Names: names, Retention: time.Duration(source.Spec.RetentionMs) * time.Millisecond,
		Paused: source.Spec.State == v1alpha1.StateStopped,
	}
}

// requests are a destination's requests of an annotation, by table.
func (s *Supervisor) requests(d *v1alpha1.SnowflakeDestination, annotation string) map[cdc.Table]string {
	value := d.Annotations[annotation]
	if value == "" {
		return nil
	}
	var byName map[string]string
	if err := json.Unmarshal([]byte(value), &byName); err != nil {
		s.Logger.Warn("a destination's requests are no JSON object of tables' requests", "destination", d.Name, "annotation", annotation, "error", err.Error())
		return nil
	}
	requests := map[cdc.Table]string{}
	for _, t := range d.SourceTables() {
		table := cdc.Table{Schema: t.Schema, Name: t.Name}
		if request := byName[table.String()]; request != "" {
			requests[table] = request
		}
	}
	return requests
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
		firstCopied := false
		if i := slices.IndexFunc(source.Status.Tables, func(s v1alpha1.TableStatus) bool { return s.Schema == t.Schema && s.Name == t.Name }); i >= 0 {
			s := source.Status.Tables[i]
			scan = Scan{State: s.Snapshot, Resyncs: s.Resyncs, Message: s.Message}
			firstCopied = s.Copied || s.Snapshot == v1alpha1.SnapshotDone
		}
		// A copy for a resync is no first copy: the other destinations of
		// the source merge its rows as changes.
		copied := scan.State == "" || scan.State == v1alpha1.SnapshotDone || scan.State == v1alpha1.SnapshotFailed
		snapshotting := !copied && len(scan.Resyncs) == 0
		table := DestinationTable{
			Table: cdc.Table{Schema: t.Schema, Name: t.Name}, Warehouse: t.WarehouseTable,
			Snapshotting: snapshotting, CopyOnly: copyOnly, Scan: scan, Stopped: t.State == v1alpha1.TableStopped,
			Copied: firstCopied, Resync: t.Resync, RowCheck: t.RowCheck,
		}
		if copyOnly {
			table.MissedChangesSince = t.MissedChangesSince.Time
		}
		tables = append(tables, withSkips(table, d, t))
	}
	return tables
}

// topicsOf are the custom source's topics of the destination that are not
// refused, each with where it joined the source.
func topicsOf(d *v1alpha1.SnowflakeDestination, source *v1alpha1.CustomSource) []DestinationTable {
	var tables []DestinationTable
	for _, t := range d.Status.Tables {
		i := slices.IndexFunc(source.Status.Topics, func(topic v1alpha1.CustomSourceTopic) bool { return topic.Name == t.Name })
		if t.State == v1alpha1.TableRefused || t.WarehouseTable == "" || i < 0 {
			continue
		}
		joined := source.Status.Topics[i].JoinedAt
		table := DestinationTable{
			Table: cdc.Table{Name: t.Name}, Warehouse: t.WarehouseTable,
			Scan: Scan{Topic: true}, Stopped: t.State == v1alpha1.TableStopped, Resync: t.Resync,
		}
		for _, at := range joined {
			// A partition missing is one made after the topic joined, all
			// of which the source wrote.
			for int(at.Partition) >= len(table.JoinedAt) {
				table.JoinedAt = append(table.JoinedAt, 0)
			}
			table.JoinedAt[at.Partition] = at.Offset
		}
		tables = append(tables, withSkips(table, d, t))
	}
	return tables
}

// withSkips gives a table the destination's skips of its topic, and says
// whether it resumes past the message it stopped at.
func withSkips(table DestinationTable, d *v1alpha1.SnowflakeDestination, t v1alpha1.DestinationTableStatus) DestinationTable {
	topic := cdc.SourceTopic(d.SourceName(), table.Table)
	for _, skip := range d.Spec.Skips {
		if skip.Topic == topic {
			table.Skips = append(table.Skips, skip)
		}
	}
	if at := t.StoppedAt; at != nil && t.State == v1alpha1.TableStopped {
		table.Resume = table.skips(at.TopicID, at.Partition, at.Offset)
	}
	return table
}

// resyncSignature sums up what a destination's resyncs wait for: its
// requests, and its tables' scans, and which of its tables resume past a
// message skipped, and the skips a resync's copy waits for, but not its own
// progress, so that its reports do not wake it.
func resyncSignature(d Destination) string {
	var tables []string
	for _, t := range d.Tables {
		tables = append(tables, tableSignature(d, t))
	}
	return strings.Join(tables, "\n")
}

// tableSignature is a table's part of the resyncSignature.
func tableSignature(d Destination, t DestinationTable) string {
	signature, _ := json.Marshal(struct {
		Table   string
		Request string
		Scan    Scan
		Resume  bool
		Skips   int
	}{t.Table.String(), d.Requests[t.Table], t.Scan, t.Resume, len(t.Skips)})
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
		changed := signature != r.signature || interval != r.interval || d.Streaming != r.destination.Streaming ||
			d.Streaming && d.Attention != r.destination.Attention
		r.destination, r.interval = d, interval
		if changed {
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
