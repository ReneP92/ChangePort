// Package sink merges the changes of a customer's Postgres sources' tables,
// and their custom sources' topics, into their Snowflake accounts, each
// table or topic into a warehouse table of its own, exactly once
// (docs/snowflake.md, The sink).
package sink

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/internal/snowflake"
	"github.com/ReneP92/changeport/internal/tail"
)

// Op is what a change did, as Debezium's op says.
type Op byte

// The ops of a table's changes.
const (
	// OpRead is a row a snapshot read.
	OpRead     Op = 'r'
	OpCreate   Op = 'c'
	OpUpdate   Op = 'u'
	OpDelete   Op = 'd'
	OpTruncate Op = 't'
)

// Change is one change of a table, as its topic holds it.
type Change struct {
	// Offset is the change's offset in its partition, which orders the
	// changes of a key, as a key's changes are all in one partition.
	Offset int64
	// Partition is the partition of the table's topic the change is in.
	Partition int32
	// partitioned says the topic has several partitions.
	partitioned bool
	Op          Op
	// Row is the row's columns after the change, by field name, or for a
	// delete those of the row's key before it; nil for a truncate.
	Row map[string]any
	// Unsent are the fields of Row whose values are not the row's, as
	// Postgres keeps a large value apart and does not send it again with an
	// update that leaves it alone.
	Unsent []string
	// XID is the lower half of the ID of the Postgres transaction that made
	// the change; 0 for a row a snapshot read.
	XID uint32
	// CommittedAt is when the change committed in Postgres, or when the
	// snapshot read the row; for a custom source's topic, when it was
	// written, as its Kafka timestamp says.
	CommittedAt time.Time
	// Table is the table's columns as the change's schemas have them; nil
	// for a truncate, which has no row.
	Table *Table
	// Size is the bytes of the change's message in its topic, key and
	// value, which the sink counts as delivered once it merges.
	Size int
}

// Place is where a message is in its topic.
type Place struct {
	Partition int32
	Offset    int64
	// Partitioned says the topic has several partitions, so that the place
	// names its partition.
	Partitioned bool
}

func (p Place) String() string {
	if p.Partitioned {
		return fmt.Sprintf("partition %d, offset %d", p.Partition, p.Offset)
	}
	return fmt.Sprintf("offset %d", p.Offset)
}

// place is where the change is in its topic.
func (c Change) place() Place {
	return Place{Partition: c.Partition, Offset: c.Offset, Partitioned: c.partitioned}
}

// Table is a table's columns as a version of its topic's schemas has them.
type Table struct {
	// Columns are how the columns land, in the schema's order.
	Columns []snowflake.Column
	// Fields are the columns' Avro field names, in the same order.
	Fields []string
	// Key are the indexes of the primary key's columns, in the key's order.
	Key []int
}

// SameColumns reports whether two versions of a table land alike, as a new
// version of a schema with the same columns does.
func (t *Table) SameColumns(other *Table) bool {
	return slices.EqualFunc(t.Columns, other.Columns, func(a, b snowflake.Column) bool {
		return a.Name == b.Name && a.Type == b.Type && a.Load == b.Load
	}) && slices.Equal(t.Fields, other.Fields) && slices.Equal(t.Key, other.Key)
}

// Decoder decodes the changes of a customer's tables, Avro in Confluent's
// wire format with the schemas of the customer's registry, as Debezium
// writes them (Decode), or as a custom source's program does (DecodeRecord).
type Decoder struct {
	Schemas tail.Schemas
	// Subjects lists custom sources' topics' subjects' versions.
	Subjects Subjects

	mu sync.Mutex
	// tables are the tables of key and value schemas decoded before.
	tables map[[2]uint32]*Table
	// subjects are custom sources' topics' subjects' versions, by subject;
	// records the tables of their key and latest value schemas, and
	// resolutions the schemas that read a value's version as the latest, by
	// the two schemas' IDs.
	subjects    map[string]*subjectIDs
	records     map[[2]uint32]*Table
	resolutions map[[2]uint32]avro.Schema
}

// ErrUndecodable is a message that is not a change Changeport can land.
var ErrUndecodable = errors.New("not a change")

// unavailableHeader is the header in which our patch of Debezium names a
// change's Unsent fields, as a JSON array (images/connect/debezium).
const unavailableHeader = "__debezium.unavailable.after"

func unsentFields(headers []kgo.RecordHeader) ([]string, error) {
	var fields []string
	for _, header := range headers {
		if header.Key != unavailableHeader {
			continue
		}
		if err := json.Unmarshal(header.Value, &fields); err != nil {
			return nil, fmt.Errorf("the header %s: %w", unavailableHeader, err)
		}
	}
	return fields, nil
}

// Decode decodes a message of a table's topic, or returns false for one
// without a change: the tombstone after a delete, which Kafka's compaction
// uses. The registry's errors are returned as they are, to be retried; a
// message that cannot be decoded is ErrUndecodable.
func (d *Decoder) Decode(ctx context.Context, at Place, key, value []byte, headers []kgo.RecordHeader) (Change, bool, error) {
	if value == nil {
		return Change{}, false, nil
	}
	valueID, valueData, err := wire(value)
	if err != nil {
		return Change{}, false, err
	}
	valueSchema, err := d.Schemas.Schema(ctx, valueID)
	if err != nil {
		return Change{}, false, fmt.Errorf("the schema of the change at %s: %w", at, err)
	}
	var envelope map[string]any
	if err := avro.Unmarshal(valueSchema, valueData, &envelope); err != nil {
		return Change{}, false, fmt.Errorf("%w: the change at %s: %w", ErrUndecodable, at, err)
	}
	op, _ := envelope["op"].(string)
	change := Change{Offset: at.Offset, Partition: at.Partition, partitioned: at.Partitioned, Op: Op(firstByte(op)), CommittedAt: committedAt(envelope), XID: transaction(envelope)}
	switch change.Op {
	case OpTruncate:
		return change, true, nil
	case OpRead, OpCreate, OpUpdate:
		change.Row = record(envelope["after"])
		if change.Unsent, err = unsentFields(headers); err != nil {
			return Change{}, false, fmt.Errorf("%w: the change at %s: %w", ErrUndecodable, at, err)
		}
	case OpDelete:
		change.Row = record(envelope["before"])
	default:
		return Change{}, false, fmt.Errorf("%w: the change at %s has the op %q", ErrUndecodable, at, op)
	}
	if change.Row == nil {
		return Change{}, false, fmt.Errorf("%w: the change at %s has no row", ErrUndecodable, at)
	}
	keyID, _, err := wire(key)
	if err != nil {
		return Change{}, false, err
	}
	if change.Table, err = d.table(ctx, keyID, valueID, valueSchema); err != nil {
		return Change{}, false, fmt.Errorf("the change at %s: %w", at, err)
	}
	return change, true, nil
}

// wire splits Confluent's wire format: a zero byte, the schema's ID in four
// bytes, then the data.
func wire(data []byte) (uint32, []byte, error) {
	if len(data) < 5 || data[0] != 0 {
		return 0, nil, fmt.Errorf("%w: not Avro in Confluent's wire format", ErrUndecodable)
	}
	return binary.BigEndian.Uint32(data[1:5]), data[5:], nil
}

func firstByte(s string) byte {
	if len(s) != 1 {
		return 0
	}
	return s[0]
}

// record is a row of a change, which the decoder keeps under its record's
// name as a union's branch.
func record(v any) map[string]any {
	wrapped, ok := v.(map[string]any)
	if !ok || len(wrapped) != 1 {
		return nil
	}
	for _, row := range wrapped {
		row, _ := row.(map[string]any)
		return row
	}
	return nil
}

// committedAt is when a change committed in Postgres, from its source, in
// microseconds where Debezium gives them.
func committedAt(envelope map[string]any) time.Time {
	source, _ := envelope["source"].(map[string]any)
	if us, ok := source["ts_us"].(int64); ok {
		return time.UnixMicro(us).UTC()
	}
	if ms, ok := source["ts_ms"].(int64); ok {
		return time.UnixMilli(ms).UTC()
	}
	return time.Time{}
}

// transaction is the lower half of a change's transaction's ID, from its
// source, or 0 if it has none.
func transaction(envelope map[string]any) uint32 {
	source, _ := envelope["source"].(map[string]any)
	n, _ := source["txId"].(int64)
	return uint32(n) //nolint:gosec // G115: Postgres's 32 bits, as Debezium reads them
}

// table returns the table of a key and a value schema.
func (d *Decoder) table(ctx context.Context, keyID, valueID uint32, valueSchema avro.Schema) (*Table, error) {
	d.mu.Lock()
	table, ok := d.tables[[2]uint32{keyID, valueID}]
	d.mu.Unlock()
	if ok {
		return table, nil
	}
	keySchema, err := d.Schemas.Schema(ctx, keyID)
	if err != nil {
		return nil, fmt.Errorf("the key's schema: %w", err)
	}
	table, err = tableOf(keySchema, valueSchema)
	if err != nil && !errors.Is(err, ErrUndecodable) {
		// A table Snowflake cannot hold stops, as a change that cannot be
		// decoded does.
		err = fmt.Errorf("%w: %w", ErrUndecodable, err)
	}
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.tables == nil {
		d.tables = map[[2]uint32]*Table{}
	}
	d.tables[[2]uint32{keyID, valueID}] = table
	return table, nil
}

// tableOf is the table of a key schema and a Debezium envelope's schema: its
// row's record, the after field's.
func tableOf(keySchema, valueSchema avro.Schema) (*Table, error) {
	envelope, ok := resolve(valueSchema).(*avro.RecordSchema)
	if !ok {
		return nil, fmt.Errorf("%w: the value's schema is not Debezium's envelope", ErrUndecodable)
	}
	var row *avro.RecordSchema
	for _, field := range envelope.Fields() {
		if field.Name() != "after" {
			continue
		}
		union, _ := resolve(field.Type()).(*avro.UnionSchema)
		for _, branch := range union.Types() {
			if r, ok := resolve(branch).(*avro.RecordSchema); ok {
				row = r
			}
		}
	}
	keyRecord, ok := resolve(keySchema).(*avro.RecordSchema)
	if row == nil || !ok {
		return nil, fmt.Errorf("%w: the schemas are not Debezium's row and key", ErrUndecodable)
	}
	table := &Table{}
	postgres := make([]string, len(row.Fields()))
	for i, field := range row.Fields() {
		postgres[i] = field.Name()
		column, err := snowflake.ColumnFor(field.Name(), field.Type())
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", field.Name(), err)
		}
		table.Columns, table.Fields = append(table.Columns, column), append(table.Fields, field.Name())
	}
	if _, err := snowflake.Columns(postgres); err != nil {
		return nil, err
	}
	for _, field := range keyRecord.Fields() {
		i := slices.Index(table.Fields, field.Name())
		if i < 0 {
			return nil, fmt.Errorf("%w: the key's column %s is not the row's", ErrUndecodable, field.Name())
		}
		table.Key = append(table.Key, i)
	}
	if len(table.Key) == 0 {
		return nil, errors.New("the table has no primary key, which its rows merge by")
	}
	return table, nil
}

func resolve(schema avro.Schema) avro.Schema {
	if ref, ok := schema.(*avro.RefSchema); ok {
		return ref.Schema()
	}
	return schema
}
