package schemachange

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hamba/avro/v2"
)

// Schemas are the schemas a Kafka Connect image wrote a source topic's row
// with: its key, and its envelope with the records that refers to.
type Schemas struct {
	Key, Envelope *avro.RecordSchema
}

// The records a new Kafka Connect image can change for every source at
// once, by the envelope's field that holds each, and the words that name
// it for customers: the envelope itself, Debezium's own records, and the
// row, whose columns hack/debezium-upgrade-test.sh names after their
// Postgres types.
var upgradedRecords = []struct {
	field, name string
	columns     bool
}{
	{"", "every message", false},
	{"source", "every message's source block", false},
	{"transaction", "the transaction block of every message", false},
	{"after", "every message's row", true},
}

// ParseSaved parses the schemas hack/debezium-upgrade-test.sh saves of a
// row: dir/key.avsc, and dir/envelope.avsc after the schemas it refers to,
// from dir/references/<subject>.avsc in the order dir/references.txt lists
// them.
func ParseSaved(dir string) (Schemas, error) {
	// A subject's name cannot reach outside dir.
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Schemas{}, err
	}
	defer func() { _ = root.Close() }()
	key, err := root.ReadFile("key.avsc")
	if err != nil {
		return Schemas{}, err
	}
	envelope, err := root.ReadFile("envelope.avsc")
	if err != nil {
		return Schemas{}, err
	}
	listed, err := root.ReadFile("references.txt")
	if err != nil {
		return Schemas{}, err
	}
	var references []string
	for _, subject := range strings.Fields(string(listed)) {
		reference, err := root.ReadFile(filepath.Join("references", subject+".avsc"))
		if err != nil {
			return Schemas{}, err
		}
		references = append(references, string(reference))
	}
	var s Schemas
	if s.Key, err = Parse(string(key)); err != nil {
		return Schemas{}, fmt.Errorf("the key: %w", err)
	}
	if s.Envelope, err = Parse(string(envelope), references...); err != nil {
		return Schemas{}, fmt.Errorf("the envelope: %w", err)
	}
	return s, nil
}

// CompareUpgrade compares the schemas two Kafka Connect images wrote a
// source topic's row with, the one before an upgrade and the one after. It
// returns what changed in plain words, for customers, and an error unless
// consumers on either image's schemas read the other's messages as they
// were meant: a change the source controller would rate breaking or
// dangerous in a table's columns (Compare) fails, as does any change of the
// key (CompareKey).
func CompareUpgrade(before, after Schemas) ([]string, error) {
	checker := avro.NewSchemaCompatibility()
	var failures []error
	if err := checker.Compatible(after.Envelope, before.Envelope); err != nil {
		failures = append(failures, fmt.Errorf("consumers on the new schemas fail on older messages: %w", err))
	}
	if err := checker.Compatible(before.Envelope, after.Envelope); err != nil {
		failures = append(failures, fmt.Errorf("consumers still on the previous schemas fail on new messages: %w", err))
	}
	var notes []string
	add := func(r Result, name string, subject func(column string) string, apart []string) {
		for _, c := range r.Changes {
			if slices.Contains(apart, c.Column) {
				continue
			}
			n := note(c, name, subject)
			notes = append(notes, n)
			if c.Severity >= Breaking {
				failures = append(failures, fmt.Errorf("%s (%s)", strings.TrimSuffix(n, "."), c.Severity))
			}
		}
	}
	for _, r := range upgradedRecords {
		old, new := before.Envelope, after.Envelope
		if r.field != "" {
			old, new = record(old, r.field), record(new, r.field)
		}
		switch {
		case old == nil && new == nil:
			continue
		case old == nil || new == nil:
			failures = append(failures, fmt.Errorf("the envelope's %s is no record in one of them", r.field))
			continue
		}
		subject := func(field string) string { return "the field " + field + " of " + r.name }
		if r.columns {
			subject = func(column string) string { return "Postgres " + strings.ReplaceAll(column, "_", " ") + " columns" }
		}
		var apart []string
		if r.field == "" {
			for _, other := range upgradedRecords[1:] {
				apart = append(apart, other.field)
			}
			// Debezium's row before a change, which is the same record.
			apart = append(apart, "before")
		}
		add(compare(old, new, false), r.name, subject, apart)
		notes = append(notes, allowedChanges(old, new, subject)...)
	}
	add(CompareKey(before.Key, after.Key), "every message's key", func(column string) string {
		return "Postgres " + strings.ReplaceAll(column, "_", " ") + " key columns"
	}, nil)
	return notes, errors.Join(failures...)
}

// record is the record an envelope's field holds, null or not.
func record(envelope *avro.RecordSchema, name string) *avro.RecordSchema {
	f := field(envelope, name)
	if f == nil {
		return nil
	}
	schema, _ := nonNull(f.Type())
	if ref, ok := schema.(*avro.RefSchema); ok {
		schema = ref.Schema()
	}
	r, _ := schema.(*avro.RecordSchema)
	return r
}

// note says in plain words what a change did to a field of the record name
// calls, which subject names.
func note(c Change, name string, subject func(field string) string) string {
	switch c.Kind {
	case ColumnAdded:
		return fmt.Sprintf("%s gains the field %s (%s).", capitalized(name), c.Column, c.To)
	case ColumnDropped:
		return fmt.Sprintf("%s loses the field %s.", capitalized(name), c.Column)
	case ColumnRenamed:
		return fmt.Sprintf("%s looks renamed to %s.", capitalized(subject(c.Column)), c.NewColumn)
	case NullAllowed:
		return capitalized(subject(c.Column)) + " may now be null."
	case NullForbidden:
		return capitalized(subject(c.Column)) + " can no longer be null."
	case DefaultChanged:
		return "The default of " + subject(c.Column) + " changed."
	}
	return fmt.Sprintf("%s went from %s to %s.", capitalized(subject(c.Column)), c.From, c.To)
}

// allowedChanges says which values Debezium allows a field both records
// have to hold that it did not before, or no longer does, such as a new
// kind of snapshot: Avro reads any string, but code that switches on the
// values may not know the new one.
func allowedChanges(old, new *avro.RecordSchema, subject func(field string) string) []string {
	var notes []string
	for _, f := range old.Fields() {
		g := field(new, f.Name())
		if g == nil {
			continue
		}
		before, after := allowed(f.Type()), allowed(g.Type())
		if added := missing(after, before); len(added) > 0 {
			notes = append(notes, fmt.Sprintf("%s may now also be %s.", capitalized(subject(f.Name())), list(added)))
		}
		if removed := missing(before, after); len(removed) > 0 {
			notes = append(notes, fmt.Sprintf("%s can no longer be %s.", capitalized(subject(f.Name())), list(removed)))
		}
	}
	return notes
}

// allowed is the values Debezium allows an enum held as a string to hold,
// null or not.
func allowed(schema avro.Schema) []string {
	schema, _ = nonNull(schema)
	p, ok := schema.(avro.PropertySchema)
	if !ok {
		return nil
	}
	parameters, _ := p.Prop("connect.parameters").(map[string]any)
	values, _ := parameters["allowed"].(string)
	if values == "" {
		return nil
	}
	return strings.Split(values, ",")
}

// missing is the values of a that b lacks.
func missing(a, b []string) []string {
	var m []string
	for _, v := range a {
		if !slices.Contains(b, v) {
			m = append(m, v)
		}
	}
	return m
}

func capitalized(s string) string { return strings.ToUpper(s[:1]) + s[1:] }
