// Package schemachange tells what a change to a Postgres table's columns does
// to the consumers of its topic. Debezium registers a new version of the
// table's row record, and of its key, after each change; this package
// compares two versions column by column and rates each change by whether
// consumers on either version can still read messages written with the
// other, and by the changes Avro's own rules miss: values that decode but
// mean something else, such as a decimal read with another scale, and a
// probable rename, which reads as a column dropped and another added.
// The design is in docs/cdc.md.
package schemachange

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/hamba/avro/v2"
)

// Severity is how much a change can hurt the topic's consumers.
type Severity int

const (
	// Safe changes are read by consumers on either version.
	Safe Severity = iota
	// Caution changes fail a consumer only once a value appears that its
	// version can't hold, such as a null where it expects none.
	Caution
	// Breaking changes fail consumers on one of the two versions.
	Breaking
	// Dangerous changes fail consumers on both versions, or decode to
	// wrong values without an error, or change the key.
	Dangerous
)

func (s Severity) String() string {
	switch s {
	case Safe:
		return "safe"
	case Caution:
		return "caution"
	case Breaking:
		return "breaking"
	case Dangerous:
		return "dangerous"
	}
	return fmt.Sprintf("Severity(%d)", int(s))
}

// Kind is what happened to a column.
type Kind string

// The kinds of change.
const (
	ColumnAdded   Kind = "ColumnAdded"
	ColumnDropped Kind = "ColumnDropped"
	// ColumnRenamed is a guess: one column dropped and one of the same type
	// added in the same version, which is all a rename shows.
	ColumnRenamed    Kind = "ColumnRenamed"
	TypeChanged      Kind = "TypeChanged"
	NullAllowed      Kind = "NullAllowed"
	NullForbidden    Kind = "NullForbidden"
	PrecisionChanged Kind = "PrecisionChanged"
	ScaleChanged     Kind = "ScaleChanged"
	DefaultChanged   Kind = "DefaultChanged"
)

// Change is one column's change.
type Change struct {
	Column string
	// NewColumn is the column's probable new name, for ColumnRenamed.
	NewColumn string
	Kind      Kind
	// From and To are the column's type before and after, such as
	// "decimal(12,2) or null"; From is empty for an added column, and To
	// for a dropped one.
	From, To string
	// FromScale and ToScale are a decimal's scales, for ScaleChanged.
	FromScale, ToScale int
	// OldReadsNew is whether a consumer on the old version reads the
	// column in messages written with the new one, by Avro's rules, and
	// NewReadsOld the other way round.
	OldReadsNew, NewReadsOld bool
	Severity                 Severity
}

// Result is what changed between two versions of a record.
type Result struct {
	Changes []Change
	// Backward is whether a consumer on the new version reads messages
	// written with the old one, and Forward the other way round, by Avro's
	// rules, as the registry decides them.
	Backward, Forward bool
	// Key is whether the versions are a key's.
	Key bool
}

// Severity is the highest of the changes' severities.
func (r Result) Severity() Severity {
	highest := Safe
	for _, c := range r.Changes {
		highest = max(highest, c.Severity)
	}
	return highest
}

// Parse parses a version of a row record or key, as the registry holds it,
// after the schemas it refers to, each after those it refers to itself.
func Parse(schema string, references ...string) (*avro.RecordSchema, error) {
	// A cache per schema keeps a version from resolving a named type that
	// only another version defined, and keeps no global state.
	cache := &avro.SchemaCache{}
	for _, reference := range references {
		if _, err := avro.ParseWithCache(reference, "", cache); err != nil {
			return nil, fmt.Errorf("a schema it refers to: %w", err)
		}
	}
	parsed, err := avro.ParseWithCache(schema, "", cache)
	if err != nil {
		return nil, err
	}
	record, ok := parsed.(*avro.RecordSchema)
	if !ok {
		return nil, fmt.Errorf("the schema is a %s, not a record", parsed.Type())
	}
	return record, nil
}

// Compare classifies the changes between two versions of a table's row
// record.
func Compare(before, after *avro.RecordSchema) Result {
	return compare(before, after)
}

// CompareKey classifies the changes between two versions of a table's key.
// Each is dangerous: a key that changes sends a row's changes to another
// partition, and compaction keeps rows under both keys.
func CompareKey(before, after *avro.RecordSchema) Result {
	r := compare(before, after)
	r.Key = true
	for i := range r.Changes {
		r.Changes[i].Severity = Dangerous
	}
	return r
}

func compare(before, after *avro.RecordSchema) Result {
	// A checker per comparison, as one marks a pair it is still checking
	// as compatible to anyone else who asks meanwhile.
	checker := avro.NewSchemaCompatibility()
	r := Result{
		Backward: checker.Compatible(after, before) == nil,
		Forward:  checker.Compatible(before, after) == nil,
	}
	var dropped, added []Change
	for _, old := range before.Fields() {
		new := field(after, old.Name())
		if new == nil {
			dropped = append(dropped, rated(Change{Column: old.Name(), Kind: ColumnDropped, From: describe(old.Type())}, old.HasDefault(), true))
			continue
		}
		if c, ok := changed(checker, old, new); ok {
			r.Changes = append(r.Changes, c)
		}
	}
	for _, new := range after.Fields() {
		if field(before, new.Name()) == nil {
			added = append(added, rated(Change{Column: new.Name(), Kind: ColumnAdded, To: describe(new.Type())}, true, new.HasDefault()))
		}
	}
	if len(dropped) == 1 && len(added) == 1 && dropped[0].From == added[0].To {
		renamed := rated(Change{Column: dropped[0].Column, NewColumn: added[0].Column, Kind: ColumnRenamed, From: dropped[0].From, To: added[0].To},
			dropped[0].OldReadsNew, added[0].NewReadsOld)
		renamed.Severity = Dangerous
		r.Changes = append(r.Changes, renamed)
		return r
	}
	r.Changes = append(r.Changes, dropped...)
	r.Changes = append(r.Changes, added...)
	return r
}

// changed classifies a column both versions have, if it changed. Its type
// and whether it allows null are rated apart, then together.
func changed(checker *avro.SchemaCompatibility, old, new *avro.Field) (Change, bool) {
	c := Change{Column: old.Name(), From: describe(old.Type()), To: describe(new.Type())}
	oldType, oldNullable := nonNull(old.Type())
	newType, newNullable := nonNull(new.Type())
	c.OldReadsNew = checker.Compatible(old.Type(), new.Type()) == nil
	c.NewReadsOld = checker.Compatible(new.Type(), old.Type()) == nil
	switch {
	case same(oldType, newType) && oldNullable == newNullable:
		if old.HasDefault() == new.HasDefault() && reflect.DeepEqual(old.Default(), new.Default()) {
			return Change{}, false
		}
		c.Kind, c.Severity = DefaultChanged, Safe
	case same(oldType, newType):
		c.Kind = NullAllowed
		if oldNullable {
			c.Kind = NullForbidden
		}
	case isDecimal(oldType) && isDecimal(newType):
		o, n := oldType.(*avro.PrimitiveSchema).Logical().(*avro.DecimalLogicalSchema),
			newType.(*avro.PrimitiveSchema).Logical().(*avro.DecimalLogicalSchema)
		switch {
		case o.Scale() != n.Scale():
			c.Kind, c.Severity = ScaleChanged, Dangerous
			c.FromScale, c.ToScale = o.Scale(), n.Scale()
		case n.Precision() > o.Precision():
			c.Kind, c.Severity = PrecisionChanged, Safe
		default:
			// Older messages can hold values wider than the new precision.
			c.Kind, c.Severity = PrecisionChanged, Caution
		}
	default:
		c = rated(c, checker.Compatible(oldType, newType) == nil, checker.Compatible(newType, oldType) == nil)
		c.Kind = TypeChanged
		if name(oldType, meaning) != name(newType, meaning) {
			// What Avro reads without an error is wrong, such as
			// milliseconds read as microseconds: Avro's rules ignore what
			// Debezium and logical types say the bytes mean.
			c.Severity = Dangerous
		}
	}
	if oldNullable != newNullable {
		c.Severity = max(c.Severity, Caution)
	}
	return c, true
}

// same is whether two types are written and read the same.
func same(a, b avro.Schema) bool {
	return name(a, full) == name(b, full) && definition(a) == definition(b)
}

// definition is a type's canonical form with the named types it refers to
// spelled out, as Avro defines a named type at its first use only, and a
// column dropped can move that definition to another.
func definition(schema avro.Schema) string {
	switch s := schema.(type) {
	case *avro.RefSchema:
		return s.Schema().String()
	case *avro.ArraySchema:
		return `{"type":"array","items":` + definition(s.Items()) + `}`
	case *avro.MapSchema:
		return `{"type":"map","values":` + definition(s.Values()) + `}`
	case *avro.UnionSchema:
		types := make([]string, len(s.Types()))
		for i, t := range s.Types() {
			types[i] = definition(t)
		}
		return "[" + strings.Join(types, ",") + "]"
	}
	return schema.String()
}

// rated rates a change by whether consumers on the old version read new
// messages, and consumers on the new version read old ones.
func rated(c Change, oldReadsNew, newReadsOld bool) Change {
	c.OldReadsNew, c.NewReadsOld = oldReadsNew, newReadsOld
	switch {
	case oldReadsNew && newReadsOld:
		c.Severity = Safe
	case oldReadsNew || newReadsOld:
		c.Severity = Breaking
	default:
		c.Severity = Dangerous
	}
	return c
}

func field(record *avro.RecordSchema, name string) *avro.Field {
	for _, f := range record.Fields() {
		if f.Name() == name {
			return f
		}
	}
	return nil
}

// nonNull is a nullable column's type without its null, as Debezium writes
// a nullable column as a union of null and its type.
func nonNull(schema avro.Schema) (avro.Schema, bool) {
	union, ok := schema.(*avro.UnionSchema)
	if !ok || len(union.Types()) != 2 || !union.Nullable() {
		return schema, false
	}
	for _, t := range union.Types() {
		if t.Type() != avro.Null {
			return t, true
		}
	}
	return schema, false
}

func isDecimal(schema avro.Schema) bool {
	p, ok := schema.(*avro.PrimitiveSchema)
	if !ok || p.Logical() == nil {
		return false
	}
	_, ok = p.Logical().(*avro.DecimalLogicalSchema)
	return ok
}

// detail is how much of a type its name says.
type detail int

const (
	// meaning names what a value means, which a change keeps when Avro
	// reads its old values as the same values: plain numbers widen, and
	// text stays text whatever Debezium says it holds.
	meaning detail = iota
	// full names the type as Debezium wrote it.
	full
)

// describe names a column's type, with what Debezium says it means, such
// as "io.debezium.time.MicroTimestamp or null".
func describe(schema avro.Schema) string {
	if t, nullable := nonNull(schema); nullable {
		return describe(t) + " or null"
	}
	return name(schema, full)
}

func name(schema avro.Schema, d detail) string {
	switch s := schema.(type) {
	case *avro.RefSchema:
		return s.Schema().FullName()
	case avro.NamedSchema:
		return s.FullName()
	case *avro.ArraySchema:
		return "array of " + itemName(s.Items(), d)
	case *avro.MapSchema:
		return "map of " + itemName(s.Values(), d)
	case *avro.UnionSchema:
		names := make([]string, len(s.Types()))
		for i, t := range s.Types() {
			names[i] = name(t, d)
		}
		return "union of " + strings.Join(names, ", ")
	case *avro.PrimitiveSchema:
		if d == meaning {
			return primitiveMeaning(s)
		}
		if decimal, ok := s.Logical().(*avro.DecimalLogicalSchema); ok {
			return fmt.Sprintf("decimal(%d,%d)", decimal.Precision(), decimal.Scale())
		}
		if connectName, ok := s.Prop("connect.name").(string); ok {
			return connectName
		}
		if s.Logical() != nil {
			return string(s.Logical().Type())
		}
		if connectType, ok := s.Prop("connect.type").(string); ok {
			return connectType
		}
		return string(s.Type())
	}
	return string(schema.Type())
}

// itemName names an array's items or a map's values, which Debezium makes
// nullable, as Postgres arrays may hold nulls.
func itemName(schema avro.Schema, d detail) string {
	if t, nullable := nonNull(schema); nullable {
		return name(t, d)
	}
	return "non-null " + name(schema, d)
}

func primitiveMeaning(s *avro.PrimitiveSchema) string {
	if decimal, ok := s.Logical().(*avro.DecimalLogicalSchema); ok {
		return fmt.Sprintf("decimal with scale %d", decimal.Scale())
	}
	if s.Type() == avro.String {
		return "string"
	}
	if connectName, ok := s.Prop("connect.name").(string); ok {
		return connectName
	}
	if s.Logical() != nil {
		return string(s.Logical().Type())
	}
	switch s.Type() {
	case avro.Int, avro.Long, avro.Float, avro.Double:
		return "number"
	}
	return string(s.Type())
}
