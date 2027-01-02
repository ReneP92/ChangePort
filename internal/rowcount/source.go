package rowcount

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ReneP92/changeport/internal/cdc"
)

// KeyColumn is a column of a table's primary key.
type KeyColumn struct {
	Name string
	// Type is the name of its type in pg_catalog, a domain's base type.
	Type string
	// Collation is its collation's name, quoted for SQL, or empty for a type
	// without one.
	Collation string
}

// TableShape is what counting a table needs to know of it.
type TableShape struct {
	// Key are the primary key's columns, in the key's order.
	Key []KeyColumn
	// EstimatedRows is Postgres's estimate, 0 before the table was first
	// analyzed.
	EstimatedRows int64
	Partitions    Partitions
}

// NotCountable is why a table cannot be counted, in words for the customer.
type NotCountable struct {
	Reason string
}

func (e NotCountable) Error() string { return e.Reason }

// ErrTableChanged means the table's key or its partitions changed while it
// was counted, so that the pieces do not add up.
var ErrTableChanged = errors.New("the table changed while it was counted")

// sizes are how many rows a count's pieces have.
type sizes struct {
	first, least, most int
}

var defaultSizes = sizes{first: 10000, least: 1000, most: 100000}

const (
	// pieceTime is how long a piece should keep the database busy.
	pieceTime = 100 * time.Millisecond
	// restTimes is how many times as long as a piece took the count rests
	// after it, which keeps one connection busy a quarter of the time.
	restTimes = 3
	// maxGrowth is how many times as large as the last a piece is at most,
	// as the last may have found its rows in memory.
	maxGrowth = 2
)

// next returns the size of the piece after one that kept the database busy
// for took.
func (s sizes) next(size int, took time.Duration) int {
	wanted := size * maxGrowth
	if took > pieceTime/maxGrowth {
		wanted = int(float64(size) * float64(pieceTime) / float64(took))
	}
	return min(max(wanted, s.least), s.most)
}

// smaller returns the size to count with after a piece that took too long,
// or false if it was the smallest.
func (s sizes) smaller(size int) (int, bool) { return max(size/10, s.least), size > s.least }

// Source counts tables of a customer's database, over one connection
// (cdc.Checker.Connect).
type Source struct {
	Conn  *pgx.Conn
	Sleep func(context.Context, time.Duration) error

	now   func() time.Time
	sizes sizes
}

// shapeQuery reads a table's primary key, its estimated rows, and its
// partitions.
const shapeQuery = `
SELECT coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord) FROM key k JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum), '{}'),
       coalesce((SELECT array_agg(base.typname::text ORDER BY k.ord)
                 FROM key k JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                 JOIN pg_type t ON t.oid = a.atttypid
                 JOIN pg_type base ON base.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END), '{}'),
       coalesce((SELECT array_agg(CASE WHEN l.oid IS NULL THEN '' ELSE format('%I.%I', n.nspname, l.collname) END ORDER BY k.ord)
                 FROM key k JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                 LEFT JOIN pg_collation l ON l.oid = a.attcollation LEFT JOIN pg_namespace n ON n.oid = l.collnamespace), '{}'),
       CASE WHEN c.relkind = 'p'
            THEN coalesce((SELECT sum(greatest(l.reltuples, 0)) FROM pg_partition_tree(c.oid) t JOIN pg_class l ON l.oid = t.relid WHERE t.isleaf), 0)
            ELSE greatest(c.reltuples, 0) END::bigint,
       c.relkind = 'p', p.ids, p.storages, p.unused
FROM pg_class c CROSS JOIN LATERAL (
  SELECT coalesce(array_agg(t.relid::oid::bigint ORDER BY t.relid::oid), '{}') AS ids,
         coalesce(array_agg(coalesce(pg_relation_filenode(t.relid)::text, '') ORDER BY t.relid::oid), '{}') AS storages,
         coalesce(array_agg(pg_relation_filenode(t.relid) IS NOT NULL AND coalesce(pg_relation_size(t.relid) = 0, false) ORDER BY t.relid::oid), '{}') AS unused
  FROM pg_partition_tree(c.oid) t WHERE c.relkind = 'p' AND t.isleaf AND t.relid <> c.oid) p
WHERE c.oid = to_regclass($1::text) AND c.relkind IN ('r', 'p')`

// Describe returns a table's shape, or NotCountable if it has none to count
// by.
func (s Source) Describe(ctx context.Context, table cdc.Table) (TableShape, error) {
	var shape TableShape
	var names, types, collations, storages []string
	var partitioned bool
	var ids []int64
	var unused []bool
	with := `WITH key AS (
  SELECT k.attnum, k.ord FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
  WHERE i.indrelid = to_regclass($1::text) AND i.indisprimary AND k.ord <= i.indnkeyatts)`
	err := s.Conn.QueryRow(ctx, with+shapeQuery, tableName(table)).Scan(&names, &types, &collations, &shape.EstimatedRows, &partitioned, &ids, &storages, &unused)
	if errors.Is(err, pgx.ErrNoRows) {
		return TableShape{}, NotCountable{Reason: "The table does not exist in Postgres."}
	}
	if err != nil {
		return TableShape{}, fmt.Errorf("reading the key of %s: %w", table, err)
	}
	if len(names) == 0 {
		return TableShape{}, NotCountable{Reason: "The table has no primary key to count it by."}
	}
	if partitioned {
		shape.Partitions = make(Partitions, len(ids))
		for i, id := range ids {
			shape.Partitions[i] = Partition{ID: id, Storage: storages[i], Unused: unused[i]}
		}
	}
	for i, name := range names {
		shape.Key = append(shape.Key, KeyColumn{Name: name, Type: types[i], Collation: collations[i]})
	}
	return shape, nil
}

func tableName(table cdc.Table) string { return pgx.Identifier{table.Schema, table.Name}.Sanitize() }

// Count counts a table in pieces, each a query and a transaction of its own,
// and calls progress with the rows counted so far after each. Given ranges,
// it counts only those, which rise and do not overlap.
func (s Source) Count(ctx context.Context, table cdc.Table, shape TableShape, progress func(rows int64), ranges ...Range) (Count, error) {
	now, sizes := s.now, s.sizes
	if now == nil {
		now = time.Now
	}
	if sizes.first == 0 {
		sizes = defaultSizes
	}
	// The primary key's index serves every piece. For a large one, or a
	// table never analyzed, Postgres may prefer to read and sort the whole
	// table.
	for _, setting := range []string{"enable_seqscan", "enable_bitmapscan"} {
		if _, err := s.Conn.Exec(ctx, "SET "+setting+" = off"); err != nil {
			return Count{}, err
		}
	}
	if len(ranges) == 0 {
		ranges = []Range{{}}
	}
	count := Count{StartedAt: time.Now(), Partitions: shape.Partitions}
	rest := ranges[0]
	var rows int64
	for size, i := sizes.first, 0; ; {
		began := now()
		piece, ended, busy, err := s.piece(ctx, table, shape, rest, size)
		took := now().Sub(began)
		switch {
		case isTimeout(err):
			smaller, ok := sizes.smaller(size)
			if !ok {
				return Count{}, NotCountable{Reason: "Postgres took longer than 10 seconds to count 1,000 of the table's rows."}
			}
			size = smaller
		case err != nil:
			return Count{}, fmt.Errorf("counting %s: %w", table, err)
		default:
			piece.Range = i
			count.Pieces = append(count.Pieces, piece)
			rows += piece.Rows
			progress(rows)
			rest.After = piece.Last
			size = sizes.next(size, busy)
			if ended {
				i++
				if i < len(ranges) {
					rest = ranges[i]
				}
			}
		}
		if i == len(ranges) {
			break
		}
		if err := s.Sleep(ctx, restTimes*took); err != nil {
			return Count{}, err
		}
	}
	count.EndedAt = time.Now()
	// Postgres publishes nothing when a partition comes, goes or is
	// truncated, so the changes do not tell what the pieces before missed.
	after, err := s.Describe(ctx, table)
	if err != nil {
		return Count{}, err
	}
	if after.Partitions.Note() != shape.Partitions.Note() || !slices.Equal(after.Key, shape.Key) {
		return Count{}, ErrTableChanged
	}
	return count, nil
}

// queryCanceled is the SQLSTATE of a query that ran into its time limit.
const queryCanceled = "57014"

func isTimeout(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == queryCanceled
}

// piece counts up to size rows of a range, and returns whether it reached
// the range's end, and how long the database was busy with it, without the
// way there and back.
func (s Source) piece(ctx context.Context, table cdc.Table, shape TableShape, of Range, size int) (piece Piece, ended bool, busy time.Duration, err error) {
	statement, args := pieceQuery(table, shape, of, size)
	var last []*string
	var snapshot string
	var milliseconds float64
	if err := s.Conn.QueryRow(ctx, statement, args...).Scan(&piece.Rows, &last, &snapshot, &milliseconds); err != nil {
		return Piece{}, false, 0, err
	}
	if piece.Snapshot, err = ParseSnapshot(snapshot); err != nil {
		return Piece{}, false, 0, err
	}
	busy = time.Duration(milliseconds * float64(time.Millisecond))
	if piece.Rows < int64(size) {
		piece.Last = of.To
		return piece, true, busy, nil
	}
	for _, text := range last {
		piece.Last = append(piece.Last, *text)
	}
	return piece, false, busy, nil
}

// pieceQuery counts up to size rows of a range, in one row whatever it
// finds: how many, the last one's key, what it saw, and the milliseconds it
// took.
func pieceQuery(table cdc.Table, shape TableShape, of Range, size int) (statement string, args []any) {
	var columns, aliased, aliases, texts []string
	conditions := []string{" WHERE true"}
	for i, column := range shape.Key {
		name, alias := pgx.Identifier{column.Name}.Sanitize(), "k"+strconv.Itoa(i+1)
		columns = append(columns, name)
		aliased = append(aliased, name+" AS "+alias)
		aliases = append(aliases, alias)
		texts = append(texts, "r."+alias+`::text COLLATE "C"`)
		if column.Type == "numeric" {
			// The source leaves such a row out (docs/cdc.md), so the
			// warehouse does not lack it.
			conditions = append(conditions, name+" <> ALL ('{NaN,Infinity,-Infinity}'::pg_catalog.numeric[])")
		}
	}
	where := strings.Join(conditions, " AND ")
	bound := func(operator string, key Key) {
		if key == nil {
			return
		}
		var bounds []string
		for i, column := range shape.Key {
			args = append(args, key[i])
			bounds = append(bounds, column.read("$"+strconv.Itoa(len(args))))
		}
		where += " AND (" + strings.Join(columns, ", ") + ") " + operator + " (" + strings.Join(bounds, ", ") + ")"
		if len(columns) > 1 {
			// Comparing rows alone does not leave out partitions.
			where += " AND " + columns[0] + " " + operator[:1] + "= " + bounds[0]
		}
	}
	bound(">", of.After)
	bound("<=", of.To)
	order := strings.Join(aliases, ", ")
	statement = `SELECT coalesce(r.n, 0), ARRAY[` + strings.Join(texts, ", ") + `], pg_current_snapshot()::text,
  (extract(epoch FROM clock_timestamp() - statement_timestamp()) * 1000)::float8
FROM (SELECT 1) one LEFT JOIN LATERAL (
  SELECT * FROM (
    SELECT ` + order + `, row_number() OVER (ORDER BY ` + order + `) AS n
    FROM (SELECT ` + strings.Join(aliased, ", ") + ` FROM ` + tableName(table) + where + ` ORDER BY ` + strings.Join(columns, ", ") + ` LIMIT ` + strconv.Itoa(size) + `) rows
  ) numbered ORDER BY n DESC LIMIT 1
) r ON true`
	return statement, args
}

// read is the SQL that reads a text as a value of the column's type.
func (c KeyColumn) read(text string) string {
	return text + "::text::" + pgx.Identifier{"pg_catalog", c.Type}.Sanitize()
}

// Comparer returns the comparer of a table's keys, which has Postgres
// compare them: nothing else sorts text as its collations do. It rests after
// each comparison as a count does after each piece.
func (s Source) Comparer(shape TableShape) Comparer { return comparer{Source: s, key: shape.Key} }

type comparer struct {
	Source
	key []KeyColumn
}

func (c comparer) AtOrBelow(ctx context.Context, comparisons []Comparison) ([]bool, error) {
	var keys, bounds, arrays, names []string
	args := make([]any, 0, 2*len(c.key))
	side := func(name string, of func(Comparison) Key) (values []string, err error) {
		for i, column := range c.key {
			texts := make([]string, len(comparisons))
			for j, comparison := range comparisons {
				key := of(comparison)
				if len(key) != len(c.key) {
					return nil, fmt.Errorf("a key of %d columns, want %d", len(key), len(c.key))
				}
				texts[j] = key[i]
			}
			args = append(args, texts)
			arrays = append(arrays, "$"+strconv.Itoa(len(args))+"::text[]")
			alias := name + strconv.Itoa(i+1)
			names = append(names, alias)
			value := column.read("u." + alias)
			if column.Collation != "" {
				value += " COLLATE " + column.Collation
			}
			values = append(values, value)
		}
		return values, nil
	}
	var err error
	if keys, err = side("k", func(c Comparison) Key { return c.Key }); err != nil {
		return nil, err
	}
	if bounds, err = side("b", func(c Comparison) Key { return c.Bound }); err != nil {
		return nil, err
	}
	began := time.Now()
	rows, err := c.Conn.Query(ctx, "SELECT ("+strings.Join(keys, ", ")+") <= ("+strings.Join(bounds, ", ")+") FROM unnest("+strings.Join(arrays, ", ")+
		") WITH ORDINALITY AS u("+strings.Join(names, ", ")+", n) ORDER BY u.n", args...)
	if err != nil {
		return nil, err
	}
	answers, err := pgx.CollectRows(rows, pgx.RowTo[bool])
	if err != nil {
		return nil, err
	}
	return answers, c.Sleep(ctx, restTimes*time.Since(began))
}
