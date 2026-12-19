package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hamba/avro/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/cdc/schemachange"
	"github.com/ReneP92/changeport/internal/events"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

// errNoRowRecord is a value schema that refers to no row record, which
// Apicurio's converter registers as a subject of its own.
var errNoRowRecord = errors.New("the value schema refers to no row record")

// errUnclassifiable is a version that can never be classified, such as one
// that doesn't parse, which is skipped rather than read again and again.
var errUnclassifiable = errors.New("the version cannot be classified")

// registryError is the registry failing to list a subject's versions, which
// ends the look at the source's other tables too.
type registryError struct{ err error }

func (e registryError) Error() string { return e.err.Error() }
func (e registryError) Unwrap() error { return e.err }

// Bounds on the schema changes a source's status keeps: per table, per
// change, and in all, which keeps its status within what one Kubernetes
// object holds.
const (
	maxSchemaChanges     = 10
	maxColumnChanges     = 20
	maxSchemaChangeBytes = 256 << 10
)

// defaultSchemaTimeout bounds a look at a source's schemas, which holds one
// of the controller's workers.
const defaultSchemaTimeout = 30 * time.Second

// schemasDue reports whether a source's schemas are due to be read.
func (r *PostgresSourceReconciler) schemasDue(source *v1alpha1.PostgresSource) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	read, ok := r.schemasChecked[string(source.UID)]
	return !ok || r.now().Sub(read) >= r.SlotInterval
}

// schemasRead remembers that a source's schemas were read, once the status
// holds what was found, and forgets sources not read for a while.
func (r *PostgresSourceReconciler) schemasRead(source *v1alpha1.PostgresSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.schemasChecked == nil {
		r.schemasChecked = map[string]time.Time{}
	}
	r.schemasChecked[string(source.UID)] = r.now()
	for uid, read := range r.schemasChecked {
		if r.now().Sub(read) > 10*r.SlotInterval {
			delete(r.schemasChecked, uid)
		}
	}
}

// checkSchemas classifies each new version of the source's tables' row
// records and keys (docs/cdc.md, Schema changes). It keeps those that can
// hurt consumers in the tables' status, and returns the timeline's event of
// each, to record once the status that holds its version is written. A table
// the registry cannot be read for is looked at again next time.
func (r *PostgresSourceReconciler) checkSchemas(ctx context.Context, source *v1alpha1.PostgresSource, status *v1alpha1.PostgresSourceStatus) []events.Event {
	timeout := r.SchemaTimeout
	if timeout == 0 {
		timeout = defaultSchemaTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var found []events.Event
	defer func() { keepWithinBudget(status) }()
	for i := range status.Tables {
		table := &status.Tables[i]
		versions, err := r.checkTable(ctx, source, table)
		for _, v := range versions {
			event := r.keep(source, table, v)
			// A millisecond apart, the console's resolution, which orders
			// events of the same time by ID: versions in their order.
			event.Time = event.Time.Add(time.Duration(len(found)) * time.Millisecond)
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

// takeAcknowledgements moves the admins' acknowledgements from the source's
// annotation into its tables' kept changes, and reports whether it holds
// any, which forgetAcknowledgements removes once the status has them. Those
// of changes no longer kept go; unreadable ones, which only a hand-written
// annotation gives, are logged and go too.
func takeAcknowledgements(ctx context.Context, source *v1alpha1.PostgresSource, status *v1alpha1.PostgresSourceStatus) bool {
	if _, ok := source.Annotations[v1alpha1.SchemaAcknowledgementsAnnotation]; !ok {
		return false
	}
	acknowledgements, err := source.SchemaAcknowledgements()
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "dropping the acknowledgements of schema changes", "source", source.Name)
	}
	for _, a := range acknowledgements {
		for i := range status.Tables {
			status.Tables[i].Acknowledge(a)
		}
	}
	return true
}

// forgetAcknowledgements removes the annotation of acknowledgements that
// the status now holds, unless the console added one meanwhile, which the
// next reconcile takes.
func (r *PostgresSourceReconciler) forgetAcknowledgements(ctx context.Context, source *v1alpha1.PostgresSource) error {
	patch := client.MergeFromWithOptions(source.DeepCopy(), client.MergeFromWithOptimisticLock{})
	delete(source.Annotations, v1alpha1.SchemaAcknowledgementsAnnotation)
	if err := r.Client.Patch(ctx, source, patch); err != nil {
		return fmt.Errorf("remove the acknowledgements of schema changes: %w", err)
	}
	return nil
}

// keepWithinBudget drops the source's kept schema changes until they fit
// maxSchemaChangeBytes, in the order dropsBefore gives.
func keepWithinBudget(status *v1alpha1.PostgresSourceStatus) {
	size := 0
	for _, table := range status.Tables {
		for _, change := range table.SchemaChanges {
			size += changeSize(change)
		}
	}
	for size > maxSchemaChangeBytes {
		table, drop := -1, -1
		for i, t := range status.Tables {
			if len(t.SchemaChanges) == 0 {
				continue
			}
			j := firstToDrop(t.SchemaChanges)
			if table < 0 || dropsBefore(t.SchemaChanges[j], status.Tables[table].SchemaChanges[drop]) {
				table, drop = i, j
			}
		}
		size -= changeSize(status.Tables[table].SchemaChanges[drop])
		status.Tables[table].SchemaChanges = slices.Delete(status.Tables[table].SchemaChanges, drop, drop+1)
	}
}

// firstToDrop returns which of a table's kept changes, oldest first, goes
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

// newVersion is a classified version of a table's row record or key.
type newVersion struct {
	part    string
	version int
	// schemaID is the registry's ID of the version's schema.
	schemaID int
	result   schemachange.Result
}

// checkTable classifies the versions of a table's value and key subjects
// registered since it last looked, and moves the table's versions on as far
// as it got. The first look at a table takes the latest versions as its
// baseline; a table that had none yet compares from its first.
func (r *PostgresSourceReconciler) checkTable(ctx context.Context, source *v1alpha1.PostgresSource, table *v1alpha1.TableStatus) ([]newVersion, error) {
	reader := schemaReader{registry: r.Registry, source: source, read: map[string]schemaregistry.RegisteredSchema{}}
	valueSubject, keySubject := table.Topic+"-value", table.Topic+"-key"
	values, err := r.Registry.Versions(ctx, source, valueSubject)
	if err != nil {
		return nil, registryError{err}
	}
	keys, err := r.Registry.Versions(ctx, source, keySubject)
	if err != nil {
		return nil, registryError{err}
	}
	if table.SchemaVersions == nil {
		table.SchemaVersions = &v1alpha1.SchemaVersions{Value: latest(values), Key: latest(keys)}
		return nil, nil
	}
	// A subject made anew, as with its topic, starts its versions again, so
	// the old one's changes concern a topic that is gone, and would share
	// their versions with the new one's.
	for part, madeAnew := range map[string]bool{
		v1alpha1.SchemaPartValue: latest(values) < table.SchemaVersions.Value,
		v1alpha1.SchemaPartKey:   latest(keys) < table.SchemaVersions.Key,
	} {
		if madeAnew {
			table.SchemaChanges = slices.DeleteFunc(table.SchemaChanges, func(c v1alpha1.SchemaChange) bool { return c.Part == part })
		}
	}
	found, err := walk(ctx, &reader, valueSubject, values, &table.SchemaVersions.Value, v1alpha1.SchemaPartValue, func(before, after int) (schemachange.Result, error) {
		// A version that only Debezium's own records changed refers to
		// the same row record, which compares unchanged.
		beforeRecord, err := reader.row(ctx, valueSubject, before)
		if err != nil {
			return schemachange.Result{}, err
		}
		afterRecord, err := reader.row(ctx, valueSubject, after)
		if err != nil {
			return schemachange.Result{}, err
		}
		return schemachange.Compare(beforeRecord, afterRecord), nil
	})
	if err != nil {
		return found, err
	}
	keyFound, err := walk(ctx, &reader, keySubject, keys, &table.SchemaVersions.Key, v1alpha1.SchemaPartKey, func(before, after int) (schemachange.Result, error) {
		beforeRecord, err := reader.record(ctx, keySubject, before)
		if err != nil {
			return schemachange.Result{}, err
		}
		afterRecord, err := reader.record(ctx, keySubject, after)
		if err != nil {
			return schemachange.Result{}, err
		}
		return schemachange.CompareKey(beforeRecord, afterRecord), nil
	})
	return append(found, keyFound...), err
}

// walk classifies a subject's versions after *last, oldest first, and moves
// *last to each it classified. A subject whose versions went, or start
// again lower, as when its topic was deleted and made anew, compares from
// its first version. A version that can't be classified is skipped, and the
// next compared with it no more.
func walk(ctx context.Context, reader *schemaReader, subject string, versions []int, last *int, part string,
	compare func(before, after int) (schemachange.Result, error),
) ([]newVersion, error) {
	if latest(versions) < *last {
		*last = 0
	}
	var found []newVersion
	var skipped error
	for _, version := range versions {
		if version <= *last {
			continue
		}
		if *last == 0 {
			*last = version
			continue
		}
		result, err := compare(*last, version)
		switch {
		case errors.Is(err, errUnclassifiable):
			skipped = err
			*last = version
			continue
		case err != nil:
			return found, err
		}
		if len(result.Changes) > 0 {
			schema, err := reader.schema(ctx, subject, version)
			if err != nil {
				return found, err
			}
			found = append(found, newVersion{part: part, version: version, schemaID: schema.ID, result: result})
		}
		*last = version
	}
	return found, skipped
}

func latest(versions []int) int {
	if len(versions) == 0 {
		return 0
	}
	return versions[len(versions)-1]
}

// keep keeps a version that can hurt consumers in the table's status, the
// newest maxSchemaChanges, and returns its event for the timeline.
func (r *PostgresSourceReconciler) keep(source *v1alpha1.PostgresSource, table *v1alpha1.TableStatus, v newVersion) events.Event {
	name := cdc.Table{Schema: table.Schema, Name: table.Name}.String()
	described := schemachange.Describe(v.result)
	message := fmt.Sprintf("Table %s of source %s changed: %s", name, source.Name, described)
	if v.part == v1alpha1.SchemaPartKey {
		message = fmt.Sprintf("The key of table %s of source %s changed: %s", name, source.Name, described)
	}
	if severity := v.result.Severity(); severity >= schemachange.Caution {
		change := v1alpha1.SchemaChange{
			At: metav1.NewTime(r.now()), Part: v.part, Version: v.version, Severity: severityName(severity),
			Message: capitalizeFirst(described),
		}
		for _, c := range v.result.Changes[:min(len(v.result.Changes), maxColumnChanges)] {
			change.Columns = append(change.Columns, v1alpha1.ColumnChange{
				Column: c.Column, NewColumn: c.NewColumn, Kind: string(c.Kind), From: c.From, To: c.To, Severity: severityName(c.Severity),
			})
		}
		table.SchemaChanges = append(table.SchemaChanges, change)
		for len(table.SchemaChanges) > maxSchemaChanges {
			drop := firstToDrop(table.SchemaChanges)
			table.SchemaChanges = slices.Delete(table.SchemaChanges, drop, drop+1)
		}
	}
	return events.Event{
		// A version recorded again, as when its status update failed,
		// shows once.
		ID:   fmt.Sprintf("schema-%s-%s-%s-%d-%d", source.UID, table.Topic, v.part, v.version, v.schemaID),
		Time: r.now(), Tenant: strings.TrimPrefix(source.Namespace, provisioning.NamespacePrefix), Kind: events.SchemaChanged,
		Message: message, Topic: table.Topic, Table: name, Source: "provisioner",
	}
}

// severityName is a severity as the status spells it, such as Caution.
func severityName(s schemachange.Severity) string {
	name := s.String()
	return strings.ToUpper(name[:1]) + name[1:]
}

// schemaReader reads versions of a source's subjects, each once, with the
// schemas they refer to.
type schemaReader struct {
	registry SchemaRegistry
	source   *v1alpha1.PostgresSource
	read     map[string]schemaregistry.RegisteredSchema
}

func (s *schemaReader) schema(ctx context.Context, subject string, version int) (schemaregistry.RegisteredSchema, error) {
	key := fmt.Sprintf("%s#%d", subject, version)
	if schema, ok := s.read[key]; ok {
		return schema, nil
	}
	schema, err := s.registry.Schema(ctx, s.source, subject, version)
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
