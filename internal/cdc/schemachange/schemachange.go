// Package schemachange tells what a change to a topic's schema does to the
// topic's consumers. Debezium registers a new version of a Postgres table's
// row record, and of its key, after each change of the table's columns, and
// a custom source's program registers those of its messages; this package
// compares two versions column by column, a column being a field of the
// record, and rates each change by whether consumers on either version can
// still read messages written with the other, and by the changes Avro's own
// rules miss: values that decode but mean something else, such as a decimal
// read with another scale, and a probable rename, which reads as a column
// dropped and another added. The design is in docs/cdc.md, and for custom
// sources in docs/custom-sources.md.
package schemachange

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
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
	// ColumnRenamed is a guess, unless the new column names the old one as
	// its alias: one column dropped and one of the same type added in the
	// same version, which is all a rename shows.
	ColumnRenamed    Kind = "ColumnRenamed"
	TypeChanged      Kind = "TypeChanged"
	NullAllowed      Kind = "NullAllowed"
	NullForbidden    Kind = "NullForbidden"
	PrecisionChanged Kind = "PrecisionChanged"
	ScaleChanged     Kind = "ScaleChanged"
	DefaultChanged   Kind = "DefaultChanged"
	// ValuesChanged is an enum that gained or lost values.
	ValuesChanged Kind = "ValuesChanged"
)

// Change is one column's change.
type Change struct {
	// Column is the column's name. A field of a record inside the row is
	// named after its record, as Address.zip, as any number of columns can
	// hold the record. For ValuesChanged it is the enum's name.
	Column string
	// NewColumn is the column's new name, for ColumnRenamed, and Aliased
	// whether the new version says so, by naming the old one as its alias.
	NewColumn string
	Aliased   bool
	Kind      Kind
	// From and To are the column's type before and after, such as
	// "decimal(12,2) or null"; From is empty for an added column, and To
	// for a dropped one.
	From, To string
	// FromScale and ToScale are a decimal's scales, for ScaleChanged.
	FromScale, ToScale int
	// Gained and Lost are an enum's new and former values, for
	// ValuesChanged.
	Gained, Lost []string
	// FromDefault and ToDefault are what consumers on the version before,
	// and after, read where a message lacks what they expect, as JSON, for
	// ColumnRenamed and ValuesChanged; empty without a default.
	FromDefault, ToDefault string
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
// record, or of a topic's value.
func Compare(before, after *avro.RecordSchema) Result {
	return compare(before, after, true)
}

// CompareKey classifies the changes between two versions of a topic's key.
// Each is dangerous: a key that changes sends a row's changes to another
// partition, and compaction keeps rows under both keys.
func CompareKey(before, after *avro.RecordSchema) Result {
	r := compare(before, after, true)
	r.Key = true
	for i := range r.Changes {
		r.Changes[i].Severity = Dangerous
	}
	return r
}

// comparison compares two versions of a record.
type comparison struct {
	checker *avro.SchemaCompatibility
	// nested compares the records and enums inside the record too, each
	// pair once, which compared holds: a record can hold itself.
	nested   bool
	compared map[[2]string]bool
}

func compare(before, after *avro.RecordSchema, nested bool) Result {
	// A checker per comparison, as one marks a pair it is still checking
	// as compatible to anyone else who asks meanwhile.
	c := comparison{checker: avro.NewSchemaCompatibility(), nested: nested, compared: map[[2]string]bool{}}
	c.first(before, after)
	return Result{
		Backward: c.reads(after, before), Forward: c.reads(before, after),
		Changes: c.records("", before, after),
	}
}

// reads is whether a consumer on reader reads what writer wrote, by Avro's
// rules.
func (c *comparison) reads(reader, writer avro.Schema) bool {
	return c.checker.Compatible(reader, writer) == nil
}

// first reports whether a pair of named types is compared for the first
// time.
func (c *comparison) first(old, new avro.NamedSchema) bool {
	pair := [2]string{old.FullName(), new.FullName()}
	if c.compared[pair] {
		return false
	}
	c.compared[pair] = true
	return true
}

// records classifies the changes between two versions of a record, whose
// columns' names start with prefix.
func (c *comparison) records(prefix string, before, after *avro.RecordSchema) []Change {
	var changes, dropped, added []Change
	aliased := map[string]bool{}
	for _, old := range before.Fields() {
		new := field(after, old.Name())
		if new == nil {
			if new = aliasing(before, after, old.Name()); new == nil {
				dropped = append(dropped, rated(Change{Column: prefix + old.Name(), Kind: ColumnDropped, From: describe(old.Type()), FromDefault: defaultOf(old)}, old.HasDefault(), true))
				continue
			}
			aliased[new.Name()] = true
			changes = append(changes, renamed(Change{
				Column: prefix + old.Name(), NewColumn: prefix + new.Name(), Aliased: true, From: describe(old.Type()), To: describe(new.Type()),
				FromDefault: defaultOf(old), ToDefault: defaultOf(new),
			}, old.HasDefault(), c.reads(new.Type(), old.Type())))
		}
		if change, ok := c.changed(prefix, old, new); ok && (change.Kind != DefaultChanged || !aliased[new.Name()]) {
			changes = append(changes, change)
		}
		if c.nested {
			changes = append(changes, c.inside(old.Type(), new.Type())...)
		}
	}
	for _, new := range after.Fields() {
		if field(before, new.Name()) == nil && !aliased[new.Name()] {
			added = append(added, rated(Change{Column: prefix + new.Name(), Kind: ColumnAdded, To: describe(new.Type()), ToDefault: defaultOf(new)}, true, new.HasDefault()))
		}
	}
	if len(dropped) == 1 && len(added) == 1 && dropped[0].From == added[0].To {
		rename := renamed(Change{
			Column: dropped[0].Column, NewColumn: added[0].Column, From: dropped[0].From, To: added[0].To,
			FromDefault: dropped[0].FromDefault, ToDefault: added[0].ToDefault,
		}, dropped[0].OldReadsNew, added[0].NewReadsOld)
		rename.Severity = Dangerous
		return append(changes, rename)
	}
	changes = append(changes, dropped...)
	return append(changes, added...)
}

// aliasing is the column after has that before lacks and that names a
// dropped column as its alias, by which Avro reads the old one's values.
func aliasing(before, after *avro.RecordSchema, dropped string) *avro.Field {
	for _, f := range after.Fields() {
		if slices.Contains(f.Aliases(), dropped) && field(before, f.Name()) == nil {
			return f
		}
	}
	return nil
}

// renamed rates a column's rename. A consumer on the previous version with
// a default for the column reads that instead of its values, without an
// error.
func renamed(c Change, oldReadsNew, newReadsOld bool) Change {
	c.Kind = ColumnRenamed
	c = rated(c, oldReadsNew, newReadsOld)
	if oldReadsNew {
		c.Severity = Dangerous
	}
	return c
}

// inside classifies the changes of the records and enums two types hold,
// such as an array's items.
func (c *comparison) inside(old, new avro.Schema) []Change {
	var changes []Change
	for _, pair := range paired(branches(old), branches(new)) {
		switch o := pair[0].(type) {
		case *avro.ArraySchema:
			changes = append(changes, c.inside(o.Items(), pair[1].(*avro.ArraySchema).Items())...)
		case *avro.MapSchema:
			changes = append(changes, c.inside(o.Values(), pair[1].(*avro.MapSchema).Values())...)
		case *avro.RecordSchema:
			if n := pair[1].(*avro.RecordSchema); c.first(o, n) {
				changes = append(changes, c.records(n.Name()+".", o, n)...)
			}
		case *avro.EnumSchema:
			if n := pair[1].(*avro.EnumSchema); c.first(o, n) {
				if change, ok := valuesChanged(o, n); ok {
					changes = append(changes, change)
				}
			}
		}
	}
	return changes
}

// paired pairs each of a union's types with its other version. A union can
// hold types that share a name but for their namespace, so those of the same
// full name go first.
func paired(old, new []avro.Schema) [][2]avro.Schema {
	var pairs [][2]avro.Schema
	old, new = slices.Clone(old), slices.Clone(new)
	for _, versions := range []func(old, new avro.NamedSchema) bool{sameFullName, sameName} {
		old = slices.DeleteFunc(old, func(o avro.Schema) bool {
			i := slices.IndexFunc(new, func(n avro.Schema) bool {
				if o.Type() != n.Type() {
					return false
				}
				named, ok := o.(avro.NamedSchema)
				return !ok || versions(named, n.(avro.NamedSchema))
			})
			if i < 0 {
				return false
			}
			pairs = append(pairs, [2]avro.Schema{o, new[i]})
			new = slices.Delete(new, i, i+1)
			return true
		})
	}
	return pairs
}

// branches are the types a value of a schema can have.
func branches(schema avro.Schema) []avro.Schema {
	union, ok := schema.(*avro.UnionSchema)
	if !ok {
		return []avro.Schema{resolved(schema)}
	}
	types := make([]avro.Schema, len(union.Types()))
	for i, t := range union.Types() {
		types[i] = resolved(t)
	}
	return types
}

// resolved is the type a reference to a named type stands for.
func resolved(schema avro.Schema) avro.Schema {
	if ref, ok := schema.(*avro.RefSchema); ok {
		return ref.Schema()
	}
	return schema
}

func sameFullName(old, new avro.NamedSchema) bool {
	return old.FullName() == new.FullName()
}

// sameName is whether two named types are versions of one, by Avro's rules.
func sameName(old, new avro.NamedSchema) bool {
	return old.Name() == new.Name() || slices.Contains(new.Aliases(), old.FullName())
}

// valuesChanged classifies an enum's change, if its values changed. It
// hurts a consumer only once a value appears that its version lacks, which
// it reads as the enum's default, if it has one.
func valuesChanged(old, new *avro.EnumSchema) (Change, bool) {
	c := Change{
		Column: new.Name(), Kind: ValuesChanged, From: old.FullName(), To: new.FullName(), Severity: Caution,
		Gained: missing(new.Symbols(), old.Symbols()), Lost: missing(old.Symbols(), new.Symbols()),
		FromDefault: old.Default(), ToDefault: new.Default(),
	}
	c.OldReadsNew = len(c.Gained) == 0 || old.HasDefault()
	c.NewReadsOld = len(c.Lost) == 0 || new.HasDefault()
	return c, len(c.Gained)+len(c.Lost) > 0
}

// defaultOf is a column's default as JSON, or empty without one, or one
// that JSON doesn't show as the value it is.
func defaultOf(f *avro.Field) string {
	if !f.HasDefault() {
		return ""
	}
	if f.Default() == nil {
		return "null"
	}
	t, _ := nonNull(f.Type())
	if primitive, ok := t.(*avro.PrimitiveSchema); !ok || primitive.Type() == avro.Bytes || primitive.Logical() != nil {
		return ""
	}
	value, _ := json.Marshal(f.Default())
	return string(value)
}

// changed classifies a column both versions have, if it changed. Its type
// and whether it allows null are rated apart, then together.
func (c *comparison) changed(prefix string, old, new *avro.Field) (Change, bool) {
	change := Change{Column: prefix + new.Name(), From: describe(old.Type()), To: describe(new.Type())}
	oldType, oldNullable := nonNull(old.Type())
	newType, newNullable := nonNull(new.Type())
	change.OldReadsNew = c.reads(old.Type(), new.Type())
	change.NewReadsOld = c.reads(new.Type(), old.Type())
	oldDecimal, newDecimal := decimal(oldType), decimal(newType)
	switch {
	case c.same(oldType, newType) && oldNullable == newNullable:
		if old.HasDefault() == new.HasDefault() && reflect.DeepEqual(old.Default(), new.Default()) {
			return Change{}, false
		}
		change.Kind, change.Severity = DefaultChanged, Safe
	case c.same(oldType, newType):
		change.Kind = NullAllowed
		if oldNullable {
			change.Kind = NullForbidden
		}
	case oldDecimal != nil && newDecimal != nil && c.reads(oldType, newType) && c.reads(newType, oldType):
		switch {
		case oldDecimal.Scale() != newDecimal.Scale():
			change.Kind, change.Severity = ScaleChanged, Dangerous
			change.FromScale, change.ToScale = oldDecimal.Scale(), newDecimal.Scale()
		case newDecimal.Precision() > oldDecimal.Precision():
			change.Kind, change.Severity = PrecisionChanged, Safe
		default:
			// Older messages can hold values wider than the new precision.
			change.Kind, change.Severity = PrecisionChanged, Caution
		}
	default:
		change = rated(change, c.reads(oldType, newType), c.reads(newType, oldType))
		change.Kind = TypeChanged
		if name(oldType, meaning) != name(newType, meaning) {
			// What Avro reads without an error is wrong, such as
			// milliseconds read as microseconds: Avro's rules ignore what
			// Debezium and logical types say the bytes mean.
			change.Severity = Dangerous
		}
	}
	if oldNullable != newNullable {
		change.Severity = max(change.Severity, Caution)
	}
	return change, true
}

// same is whether two types are written and read the same, but for the
// records and enums inside them when those are compared apart.
func (c *comparison) same(a, b avro.Schema) bool {
	return name(a, full) == name(b, full) && c.definition(a) == c.definition(b)
}

// definition is a type's canonical form with the named types it refers to
// spelled out, as Avro defines a named type at its first use only, and a
// column dropped can move that definition to another.
func (c *comparison) definition(schema avro.Schema) string {
	switch s := resolved(schema).(type) {
	case *avro.RecordSchema, *avro.EnumSchema:
		if c.nested {
			return s.(avro.NamedSchema).FullName()
		}
		return s.String()
	case *avro.ArraySchema:
		return `{"type":"array","items":` + c.definition(s.Items()) + `}`
	case *avro.MapSchema:
		return `{"type":"map","values":` + c.definition(s.Values()) + `}`
	case *avro.UnionSchema:
		types := make([]string, len(s.Types()))
		for i, t := range s.Types() {
			types[i] = c.definition(t)
		}
		return "[" + strings.Join(types, ",") + "]"
	default:
		return s.String()
	}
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

// decimal is what a type says of the decimals it holds, or nil if it holds
// none.
func decimal(schema avro.Schema) *avro.DecimalLogicalSchema {
	s, ok := resolved(schema).(avro.LogicalTypeSchema)
	if !ok {
		return nil
	}
	d, _ := s.Logical().(*avro.DecimalLogicalSchema)
	return d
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
	if decimal := decimal(schema); decimal != nil {
		if d == meaning {
			return fmt.Sprintf("decimal with scale %d", decimal.Scale())
		}
		return fmt.Sprintf("decimal(%d,%d)", decimal.Precision(), decimal.Scale())
	}
	switch s := resolved(schema).(type) {
	case avro.NamedSchema:
		if d == meaning {
			// Avro reads a named type only as one of its name, but for its
			// namespace.
			return string(s.Type())
		}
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
		if d == meaning {
			// Avro finds a value's type in a union whatever its place.
			slices.Sort(names)
		}
		return "union of " + strings.Join(names, ", ")
	case *avro.PrimitiveSchema:
		if d == meaning {
			return primitiveMeaning(s)
		}
		if connectName, ok := s.Prop("connect.name").(string); ok {
			return connectName
		}
		if logical := logicalType(s); logical != "" {
			return logical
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

// logicalType is a primitive type's logical type, or empty without one. The
// Avro library keeps one it doesn't know, such as timestamp-nanos, as a mere
// property.
func logicalType(s *avro.PrimitiveSchema) string {
	if s.Logical() != nil {
		return string(s.Logical().Type())
	}
	unknown, _ := s.Prop("logicalType").(string)
	return unknown
}

func primitiveMeaning(s *avro.PrimitiveSchema) string {
	if s.Type() == avro.String {
		return "string"
	}
	if connectName, ok := s.Prop("connect.name").(string); ok {
		return connectName
	}
	if logical := logicalType(s); logical != "" {
		return logical
	}
	switch s.Type() {
	case avro.Int, avro.Long, avro.Float, avro.Double:
		return "number"
	}
	return string(s.Type())
}
