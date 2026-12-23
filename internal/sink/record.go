package sink

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/hamba/avro/v2"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// Subjects lists the versions of the registry's subjects.
type Subjects interface {
	// SubjectIDs returns the IDs of a subject's versions, oldest first, or
	// none when the registry has no such subject.
	SubjectIDs(ctx context.Context, subject string) ([]uint32, error)
}

// subjectIDs are a subject's versions' IDs as the decoder last read them.
type subjectIDs struct {
	ids []uint32
	// stale says they are read again before they are used next.
	stale bool
}

// latest is the ID of the subject's latest version, or false if it has none.
func (s *subjectIDs) latest() (uint32, bool) {
	if len(s.ids) == 0 {
		return 0, false
	}
	return s.ids[len(s.ids)-1], true
}

// ForgetSubjects makes the decoder read a topic's subjects again before it
// decodes its next message, so that a read of the topic takes the latest
// value schema there is as it starts.
func (d *Decoder) ForgetSubjects(topic string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, subject := range []string{topic + "-key", topic + "-value"} {
		if s, ok := d.subjects[subject]; ok {
			s.stale = true
		}
	}
}

// versions returns a subject's versions' IDs, reading them again if they
// are stale or lack id, as when the subject has a version newer than the
// decoder knows; an id of 0 asks for none.
func (d *Decoder) versions(ctx context.Context, subject string, id uint32) (*subjectIDs, error) {
	d.mu.Lock()
	s, ok := d.subjects[subject]
	if ok && !s.stale && (id == 0 || slices.Contains(s.ids, id)) {
		d.mu.Unlock()
		return s, nil
	}
	d.mu.Unlock()
	ids, err := d.Subjects.SubjectIDs(ctx, subject)
	if err != nil {
		return nil, err
	}
	s = &subjectIDs{ids: ids}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.subjects == nil {
		d.subjects = map[string]*subjectIDs{}
	}
	d.subjects[subject] = s
	return s, nil
}

// DecodeRecord decodes a message of a custom source's topic
// (docs/custom-sources.md, Landing in Snowflake): its key is an Avro record,
// its value an Avro record, the row as it now is, which merges as an
// update, or none, a tombstone, which deletes the row the key names. The
// row is the value as the topic's latest value schema reads it, a field its
// writer's schema lacks taking its default, as any Avro consumer on the
// latest schema reads it; the latest is the one the decoder read as the
// topic's read started (ForgetSubjects), or a newer one a message has. The
// key's and the value's schemas must be versions of the topic's subjects,
// <topic>-key and <topic>-value. A tombstone before the topic has a value
// schema changes nothing, and returns false. The registry's errors are
// returned as they are, to be retried; a message that breaks the rules is
// ErrUndecodable.
func (d *Decoder) DecodeRecord(ctx context.Context, topic string, at Place, key, value []byte, writtenAt time.Time) (Change, bool, error) {
	undecodable := func(format string, args ...any) error {
		return fmt.Errorf("%w: the message at %s %s", ErrUndecodable, at, fmt.Sprintf(format, args...))
	}
	if key == nil {
		return Change{}, false, undecodable("has no key, which its row merges by")
	}
	keyID, keyData, err := wire(key)
	if err != nil {
		return Change{}, false, undecodable("has a key that is not Avro in Confluent's wire format")
	}
	keySubject, valueSubject := topic+"-key", topic+"-value"
	keys, err := d.versions(ctx, keySubject, keyID)
	if err != nil {
		return Change{}, false, fmt.Errorf("the schemas of the message at %s: %w", at, err)
	}
	if !slices.Contains(keys.ids, keyID) {
		return Change{}, false, undecodable("has a key of schema %d, which is no version of %s: its writer must use the topic's own schemas", keyID, keySubject)
	}
	var valueID uint32
	var valueData []byte
	if value != nil {
		if valueID, valueData, err = wire(value); err != nil {
			return Change{}, false, undecodable("has a value that is not Avro in Confluent's wire format")
		}
	}
	values, err := d.versions(ctx, valueSubject, valueID)
	if err != nil {
		return Change{}, false, fmt.Errorf("the schemas of the message at %s: %w", at, err)
	}
	latestID, ok := values.latest()
	if value == nil && !ok {
		return Change{}, false, nil
	}
	if value != nil && !slices.Contains(values.ids, valueID) {
		return Change{}, false, undecodable("has a value of schema %d, which is no version of %s: its writer must use the topic's own schemas", valueID, valueSubject)
	}
	table, keySchema, latest, err := d.recordTable(ctx, keyID, latestID)
	var schemas *schemasError
	if errors.As(err, &schemas) {
		// Only a message of an earlier key version is to blame, and only
		// while the latest versions land together.
		messageErr := schemas.err
		latestKey, _ := keys.latest()
		if keyID != latestKey {
			_, _, _, err = d.recordTable(ctx, latestKey, latestID)
			switch {
			case err == nil:
				return Change{}, false, undecodable("has a key of schema %d, an earlier version of %s, which cannot land with the latest version of %s: %v", keyID, keySubject, valueSubject, messageErr)
			case !errors.As(err, &schemas):
				return Change{}, false, fmt.Errorf("the message at %s: %w", at, err)
			}
		}
		return Change{}, false, fmt.Errorf("%w: the latest versions of %s and %s cannot land: %w. Register a version of %s the table can land, and it goes on at its next catch-up",
			ErrSchemasUnlandable, keySubject, valueSubject, schemas.err, valueSubject)
	}
	if err != nil {
		return Change{}, false, fmt.Errorf("the message at %s: %w", at, err)
	}
	var keyRow map[string]any
	if err := avro.Unmarshal(keySchema, keyData, &keyRow); err != nil {
		return Change{}, false, undecodable("has a key its schema cannot read: %v", err)
	}
	change := Change{Offset: at.Offset, Partition: at.Partition, partitioned: at.Partitioned, CommittedAt: writtenAt.UTC(), Table: table}
	if value == nil {
		change.Op, change.Row = OpDelete, keyRow
		return change, true, nil
	}
	reader, err := d.resolved(ctx, valueID, latestID, latest)
	if err != nil {
		return Change{}, false, fmt.Errorf("the message at %s: %w", at, err)
	}
	var row map[string]any
	if err := avro.Unmarshal(reader, valueData, &row); err != nil {
		return Change{}, false, undecodable("has a value its schema cannot read: %v", err)
	}
	for _, i := range table.Key {
		column, field := table.Columns[i], table.Fields[i]
		inKey, keyErr := column.Text(keyRow[field])
		inValue, valueErr := column.Text(row[field])
		if err := errors.Join(keyErr, valueErr); err != nil {
			return Change{}, false, undecodable("has a key the table cannot hold: %v", err)
		}
		if !equalText(inKey, inValue) {
			return Change{}, false, undecodable("has a key whose %s is %s, and a value whose %s is %s: its key must be its row's", field, shown(inKey), field, shown(inValue))
		}
	}
	change.Op, change.Row = OpUpdate, row
	return change, true, nil
}

func equalText(a, b *string) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func shown(text *string) string {
	if text == nil {
		return "null"
	}
	return fmt.Sprintf("%q", *text)
}

// recordTable returns the table of a custom source's topic's key schema and
// latest value schema, with the two schemas.
func (d *Decoder) recordTable(ctx context.Context, keyID, valueID uint32) (*Table, avro.Schema, avro.Schema, error) {
	keySchema, err := d.Schemas.Schema(ctx, keyID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("the key's schema: %w", err)
	}
	valueSchema, err := d.Schemas.Schema(ctx, valueID)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("the value's schema: %w", err)
	}
	d.mu.Lock()
	table, ok := d.records[[2]uint32{keyID, valueID}]
	d.mu.Unlock()
	if ok {
		return table, keySchema, valueSchema, nil
	}
	if table, err = recordTableOf(keySchema, valueSchema); err != nil {
		return nil, nil, nil, &schemasError{err: err}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.records == nil {
		d.records = map[[2]uint32]*Table{}
	}
	d.records[[2]uint32{keyID, valueID}] = table
	return table, keySchema, valueSchema, nil
}

// resolved returns the schema that reads a value written with the schema of
// writerID as the reader's, of readerID, reads it.
func (d *Decoder) resolved(ctx context.Context, writerID, readerID uint32, reader avro.Schema) (avro.Schema, error) {
	if writerID == readerID {
		return reader, nil
	}
	d.mu.Lock()
	schema, ok := d.resolutions[[2]uint32{writerID, readerID}]
	d.mu.Unlock()
	if ok {
		return schema, nil
	}
	writer, err := d.Schemas.Schema(ctx, writerID)
	if err != nil {
		return nil, fmt.Errorf("the value's schema: %w", err)
	}
	if schema, err = avro.NewSchemaCompatibility().Resolve(reader, writer); err != nil {
		// The registry holds the topic's versions fully compatible, so only
		// versions from before the topic joined can be so.
		return nil, fmt.Errorf("%w: its value's schema %d cannot be read as the topic's latest, %d: %w", ErrUndecodable, writerID, readerID, err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.resolutions == nil {
		d.resolutions = map[[2]uint32]avro.Schema{}
	}
	d.resolutions[[2]uint32{writerID, readerID}] = schema
	return schema, nil
}

// ErrSchemasUnlandable is a custom source's topic whose latest schemas no
// table can land, such as a value schema without the key's fields: no
// message of the topic lands until a later version of its value schema can,
// so it is no message to skip.
var ErrSchemasUnlandable = errors.New("the topic's schemas cannot land")

// schemasError is why a key schema and a value schema make no table.
type schemasError struct{ err error }

func (e *schemasError) Error() string { return e.err.Error() }
func (e *schemasError) Unwrap() error { return e.err }

// recordTableOf is the table of a custom source's topic's key and value
// schemas: its columns are the value record's fields, and its key the key
// record's, each a value field of the same name that lands alike.
func recordTableOf(keySchema, valueSchema avro.Schema) (*Table, error) {
	valueRecord, ok := resolve(valueSchema).(*avro.RecordSchema)
	if !ok {
		return nil, errors.New("the value schema is no Avro record")
	}
	keyRecord, ok := resolve(keySchema).(*avro.RecordSchema)
	if !ok {
		return nil, errors.New("the key schema is no Avro record, whose fields the rows merge by")
	}
	table := &Table{}
	names := make([]string, len(valueRecord.Fields()))
	for i, field := range valueRecord.Fields() {
		names[i] = field.Name()
		column, err := snowflake.ColumnFor(field.Name(), field.Type())
		if err != nil {
			return nil, err
		}
		table.Columns, table.Fields = append(table.Columns, column), append(table.Fields, field.Name())
	}
	if _, err := snowflake.Columns(names); err != nil {
		return nil, err
	}
	for _, field := range keyRecord.Fields() {
		i := slices.Index(table.Fields, field.Name())
		if i < 0 {
			return nil, fmt.Errorf("the key's field %s is not the value's", field.Name())
		}
		column, err := snowflake.ColumnFor(field.Name(), field.Type())
		if err != nil {
			return nil, err
		}
		if value := table.Columns[i]; column.Type != value.Type || column.Load != value.Load {
			return nil, fmt.Errorf("the key's field %s lands as %s, and the value's as %s", field.Name(), column.Type, value.Type)
		}
		table.Key = append(table.Key, i)
	}
	if len(table.Key) == 0 {
		return nil, errors.New("the key's record has no fields, which the rows merge by")
	}
	return table, nil
}
