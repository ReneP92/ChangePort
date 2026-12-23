package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/cdc/schemachange"
	"github.com/ReneP92/changeport/internal/events"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

// errNoRowRecord is a value schema that refers to no row record, which
// Apicurio's converter registers as a subject of its own.
var errNoRowRecord = errors.New("the value schema refers to no row record")

// errUnclassifiable is a version that can never be classified, such as one
// that doesn't parse, which is skipped rather than read again and again.
var errUnclassifiable = errors.New("the version cannot be classified")

// registryError is the registry failing to list a subject's versions, which
// ends the look at a source's other tables too.
type registryError struct{ err error }

func (e registryError) Error() string { return e.err.Error() }
func (e registryError) Unwrap() error { return e.err }

// Bounds on the schema changes a status keeps: per topic, per change, and
// in all, which keeps it within what one Kubernetes object holds.
const (
	maxSchemaChanges     = 10
	maxColumnChanges     = 20
	maxSchemaChangeBytes = 256 << 10
)

// defaultSchemaTimeout bounds a look at a resource's schemas, which holds one
// of the controller's workers.
const defaultSchemaTimeout = 30 * time.Second

// looks remembers when each resource's schemas were last read, by UID.
type looks struct {
	mu sync.Mutex
	at map[types.UID]time.Time
}

// due reports whether a resource's schemas are due to be read, every
// interval.
func (l *looks) due(uid types.UID, now time.Time, interval time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	at, ok := l.at[uid]
	return !ok || now.Sub(at) >= interval
}

// done remembers that a resource's schemas were read, once its status holds
// what was found, and forgets resources not read for a while.
func (l *looks) done(uid types.UID, now time.Time, interval time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.at == nil {
		l.at = map[types.UID]time.Time{}
	}
	l.at[uid] = now
	for other, at := range l.at {
		if now.Sub(at) > 10*interval {
			delete(l.at, other)
		}
	}
}

// checkSchemas classifies each new version of the source's tables' row
// records and keys (docs/cdc.md, Schema changes). It keeps those that can
// hurt consumers in the tables' status, and returns the timeline's event of
// each, to record once the status that holds its version is written. A table
// the registry cannot be read for is looked at again next time.
func (r *PostgresSourceReconciler) checkSchemas(ctx context.Context, source *v1alpha1.PostgresSource, status *v1alpha1.PostgresSourceStatus) []events.Event {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(r.SchemaTimeout, defaultSchemaTimeout))
	defer cancel()
	var found []events.Event
	defer func() {
		histories := make([]*v1alpha1.SchemaHistory, len(status.Tables))
		for i := range status.Tables {
			histories[i] = &status.Tables[i].SchemaHistory
		}
		keepWithinBudget(histories...)
	}()
	for i := range status.Tables {
		table := &status.Tables[i]
		name := cdc.Table{Schema: table.Schema, Name: table.Name}.String()
		// The value is the envelope, which refers to the row record.
		reader := newSchemaReader(r.Registry, source.Namespace)
		versions, err := reader.check(ctx, table.Topic, &table.SchemaHistory, reader.row)
		for _, v := range versions {
			described := keep(&table.SchemaHistory, v, r.now(), schemachange.Columns)
			message := fmt.Sprintf("Table %s of source %s changed: %s", name, source.Name, described)
			if v.part == v1alpha1.SchemaPartKey {
				message = fmt.Sprintf("The key of table %s of source %s changed: %s", name, source.Name, described)
			}
			event := schemaChanged(source, table.Topic, v, after(r.now(), len(found)), message)
			event.Table = name
			found = append(found, event)
		}
		if err != nil {
			ctrl.LoggerFrom(ctx).Info("could not read a table's schemas", "source", source.Name, "table", table.Schema+"."+table.Name, "error", err.Error())
		}
		if errors.As(err, new(registryError)) || ctx.Err() != nil {
			break
		}
	}
	return found
}

// takeAcknowledgements gives take each of the admins' acknowledgements that
// the resource's annotation holds, to move into its status, and reports
// whether it has the annotation, which forgetAcknowledgements removes once
// the status has them. Those of changes no longer kept go; unreadable ones,
// which only a hand-written annotation gives, are logged and go too.
func takeAcknowledgements(ctx context.Context, object client.Object, take func(v1alpha1.SchemaChangeAcknowledgement)) bool {
	if _, ok := object.GetAnnotations()[v1alpha1.SchemaAcknowledgementsAnnotation]; !ok {
		return false
	}
	acknowledgements, err := v1alpha1.SchemaAcknowledgements(object)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "dropping the acknowledgements of schema changes", "name", object.GetName())
	}
	for _, a := range acknowledgements {
		take(a)
	}
	return true
}

// forgetAcknowledgements removes the annotation of acknowledgements that
// the status now holds, unless the console added one meanwhile, which the
// next reconcile takes.
func forgetAcknowledgements(ctx context.Context, c client.Client, object client.Object) error {
	patch := client.MergeFromWithOptions(object.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
	annotations := object.GetAnnotations()
	delete(annotations, v1alpha1.SchemaAcknowledgementsAnnotation)
	object.SetAnnotations(annotations)
	if err := c.Patch(ctx, object, patch); err != nil {
		return fmt.Errorf("remove the acknowledgements of schema changes: %w", err)
	}
	return nil
}

// keepWithinBudget drops the kept schema changes of the topics of one
// status until they fit maxSchemaChangeBytes, in the order dropsBefore
// gives.
func keepWithinBudget(histories ...*v1alpha1.SchemaHistory) {
	size := 0
	for _, history := range histories {
		for _, change := range history.SchemaChanges {
			size += changeSize(change)
		}
	}
	for size > maxSchemaChangeBytes {
		var from *v1alpha1.SchemaHistory
		drop := -1
		for _, history := range histories {
			if len(history.SchemaChanges) == 0 {
				continue
			}
			i := firstToDrop(history.SchemaChanges)
			if from == nil || dropsBefore(history.SchemaChanges[i], from.SchemaChanges[drop]) {
				from, drop = history, i
			}
		}
		size -= changeSize(from.SchemaChanges[drop])
		from.SchemaChanges = slices.Delete(from.SchemaChanges, drop, drop+1)
	}
}

// firstToDrop returns which of a topic's kept changes, oldest first, goes
// first, in the order dropsBefore gives.
func firstToDrop(changes []v1alpha1.SchemaChange) int {
	first := 0
	for i, change := range changes[1:] {
		if dropsBefore(change, changes[first]) {
			first = i + 1
		}
	}
	return first
}

// dropsBefore reports whether change a goes before change b: acknowledged
// ones first, as someone has seen them, then cautious ones, as the others
// alert, then older ones.
func dropsBefore(a, b v1alpha1.SchemaChange) bool {
	if dropRank(a) != dropRank(b) {
		return dropRank(a) < dropRank(b)
	}
	return a.At.Before(&b.At)
}

func dropRank(change v1alpha1.SchemaChange) int {
	switch {
	case change.AcknowledgedBy != "":
		return 0
	case change.Severity == severityName(schemachange.Caution):
		return 1
	}
	return 2
}

// changeSize is about how many bytes a change takes in the status.
func changeSize(change v1alpha1.SchemaChange) int {
	encoded, _ := json.Marshal(change)
	return len(encoded)
}

// newVersion is a classified version of a topic's value or key.
type newVersion struct {
	part    string
	version int
	// schemaID is the registry's ID of the version's schema.
	schemaID int
	result   schemachange.Result
}

// recordOf reads the record of a version of a subject to compare.
type recordOf func(ctx context.Context, subject string, version int) (*avro.RecordSchema, error)

// check classifies the versions of a topic's value and key subjects
// registered since it last looked, comparing the records value reads, and
// moves the history's versions on as far as it got. The first look at a
// topic takes the latest versions as its baseline; a topic that had none
// yet compares from its first.
func (s *schemaReader) check(ctx context.Context, topic string, history *v1alpha1.SchemaHistory, value recordOf) ([]newVersion, error) {
	valueSubject, keySubject := topic+"-value", topic+"-key"
	values, err := s.registry.Versions(ctx, s.namespace, valueSubject)
	if err != nil {
		return nil, registryError{err}
	}
	keys, err := s.registry.Versions(ctx, s.namespace, keySubject)
	if err != nil {
		return nil, registryError{err}
	}
	if history.SchemaVersions == nil {
		history.SchemaVersions = &v1alpha1.SchemaVersions{Value: latest(values), Key: latest(keys)}
		return nil, nil
	}
	// A subject made anew, as with its topic, starts its versions again, so
	// the old one's changes concern a topic that is gone, and would share
	// their versions with the new one's.
	for part, madeAnew := range map[string]bool{
		v1alpha1.SchemaPartValue: latest(values) < history.SchemaVersions.Value,
		v1alpha1.SchemaPartKey:   latest(keys) < history.SchemaVersions.Key,
	} {
		if madeAnew {
			history.SchemaChanges = slices.DeleteFunc(history.SchemaChanges, func(c v1alpha1.SchemaChange) bool { return c.Part == part })
		}
	}
	found, err := s.walk(ctx, valueSubject, values, &history.SchemaVersions.Value, v1alpha1.SchemaPartValue, value, schemachange.Compare)
	if err != nil && !errors.Is(err, errUnclassifiable) {
		return found, err
	}
	keyFound, keyErr := s.walk(ctx, keySubject, keys, &history.SchemaVersions.Key, v1alpha1.SchemaPartKey, s.record, schemachange.CompareKey)
	return append(found, keyFound...), errors.Join(err, keyErr)
}

// walk classifies a subject's versions after *last, oldest first, each
// against the one before it, and moves *last to each it classified. A
// subject whose versions went, or start again lower, as when its topic was
// deleted and made anew, compares from its first version. A version that
// can't be classified is skipped.
func (s *schemaReader) walk(ctx context.Context, subject string, versions []int, last *int, part string,
	record recordOf, compare func(before, after *avro.RecordSchema) schemachange.Result,
) ([]newVersion, error) {
	if latest(versions) < *last {
		*last = 0
	}
	var found []newVersion
	var skipped error
	// The one before in the list, as the registry may no longer have *last.
	previous := 0
	for _, version := range versions {
		if version <= *last || previous == 0 {
			previous, *last = version, max(version, *last)
			continue
		}
		before, err := record(ctx, subject, previous)
		if err == nil {
			var after *avro.RecordSchema
			if after, err = record(ctx, subject, version); err == nil {
				if result := compare(before, after); len(result.Changes) > 0 {
					schema, err := s.schema(ctx, subject, version)
					if err != nil {
						return found, err
					}
					found = append(found, newVersion{part: part, version: version, schemaID: schema.ID, result: result})
				}
			}
		}
		switch {
		case errors.Is(err, errUnclassifiable):
			skipped = err
		case err != nil:
			return found, err
		}
		previous, *last = version, version
	}
	return found, skipped
}

func latest(versions []int) int {
	if len(versions) == 0 {
		return 0
	}
	return versions[len(versions)-1]
}

// keep keeps a version that can hurt consumers in the topic's history, the
// newest maxSchemaChanges, and returns what it changed, in words.
func keep(history *v1alpha1.SchemaHistory, v newVersion, now time.Time, unit schemachange.Unit) string {
	described := schemachange.Describe(v.result, unit)
	severity := v.result.Severity()
	if severity < schemachange.Caution {
		return described
	}
	change := v1alpha1.SchemaChange{
		At: metav1.NewTime(now), Part: v.part, Version: v.version, Severity: severityName(severity),
		Message: capitalizeFirst(described),
	}
	for _, c := range v.result.Changes[:min(len(v.result.Changes), maxColumnChanges)] {
		c = c.Shortened()
		change.Columns = append(change.Columns, v1alpha1.ColumnChange{
			Column: c.Column, NewColumn: c.NewColumn, Kind: string(c.Kind), From: c.From, To: c.To, Severity: severityName(c.Severity),
		})
	}
	history.SchemaChanges = append(history.SchemaChanges, change)
	for len(history.SchemaChanges) > maxSchemaChanges {
		drop := firstToDrop(history.SchemaChanges)
		history.SchemaChanges = slices.Delete(history.SchemaChanges, drop, drop+1)
	}
	return described
}

// schemaChanged is the timeline's event of a version of a topic's schemas,
// which owner's status keeps.
func schemaChanged(owner client.Object, topic string, v newVersion, at time.Time, message string) events.Event {
	return events.Event{
		// A version recorded again, as when its status update failed,
		// shows once.
		ID:   fmt.Sprintf("schema-%s-%s-%s-%d-%d", owner.GetUID(), topic, v.part, v.version, v.schemaID),
		Time: at, Tenant: schemaregistry.CustomerID(owner.GetNamespace()), Kind: events.SchemaChanged,
		Message: message, Topic: topic, Source: "provisioner",
	}
}

// after is the time of the event found after n others at now: a millisecond
// apart, the console's resolution, which orders events of the same time by
// ID, so that versions show in their order.
func after(now time.Time, n int) time.Time { return now.Add(time.Duration(n) * time.Millisecond) }

// severityName is a severity as the status spells it, such as Caution.
func severityName(s schemachange.Severity) string {
	name := s.String()
	return strings.ToUpper(name[:1]) + name[1:]
}

// schemaReader reads versions of the subjects of the registry in a
// customer's namespace, each once, with the schemas they refer to.
type schemaReader struct {
	registry  SchemaRegistry
	namespace string
	read      map[string]schemaregistry.RegisteredSchema
}

func newSchemaReader(registry SchemaRegistry, namespace string) *schemaReader {
	return &schemaReader{registry: registry, namespace: namespace, read: map[string]schemaregistry.RegisteredSchema{}}
}

func (s *schemaReader) schema(ctx context.Context, subject string, version int) (schemaregistry.RegisteredSchema, error) {
	key := fmt.Sprintf("%s#%d", subject, version)
	if schema, ok := s.read[key]; ok {
		return schema, nil
	}
	schema, err := s.registry.Schema(ctx, s.namespace, subject, version)
	if err != nil {
		return schemaregistry.RegisteredSchema{}, err
	}
	s.read[key] = schema
	return schema, nil
}

// record reads and parses a version of a subject.
func (s *schemaReader) record(ctx context.Context, subject string, version int) (*avro.RecordSchema, error) {
	schema, err := s.schema(ctx, subject, version)
	if err != nil {
		return nil, err
	}
	var references []string
	if err := s.references(ctx, schema.References, map[string]bool{}, &references); err != nil {
		return nil, err
	}
	record, err := schemachange.Parse(schema.Schema, references...)
	if err != nil {
		return nil, fmt.Errorf("%w: parse version %d of %s: %w", errUnclassifiable, version, subject, err)
	}
	return record, nil
}

// references appends the schemas references name to out, each after those
// it refers to itself, once.
func (s *schemaReader) references(ctx context.Context, references []schemaregistry.SchemaReference, seen map[string]bool, out *[]string) error {
	for _, reference := range references {
		key := fmt.Sprintf("%s#%d", reference.Subject, reference.Version)
		if seen[key] {
			continue
		}
		seen[key] = true
		schema, err := s.schema(ctx, reference.Subject, reference.Version)
		if err != nil {
			return err
		}
		if err := s.references(ctx, schema.References, seen, out); err != nil {
			return err
		}
		*out = append(*out, schema.Schema)
	}
	return nil
}

// row reads the row record a version of a table's value subject, the
// envelope, refers to.
func (s *schemaReader) row(ctx context.Context, subject string, version int) (*avro.RecordSchema, error) {
	envelope, err := s.schema(ctx, subject, version)
	if err != nil {
		return nil, err
	}
	for _, reference := range envelope.References {
		if strings.HasSuffix(reference.Name, ".Value") {
			return s.record(ctx, reference.Subject, reference.Version)
		}
	}
	return nil, fmt.Errorf("%w: version %d of %s: %w", errUnclassifiable, version, subject, errNoRowRecord)
}
