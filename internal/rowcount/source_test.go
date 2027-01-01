package rowcount

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/postgrestest"
)

// server is a Postgres server of a test's own.
type server struct {
	port  int
	certs postgrestest.PKI
}

func startServer(t *testing.T, image string, settings ...string) server {
	t.Helper()
	certs := postgrestest.NewPKI(t)
	return server{port: postgrestest.Start(t, image, certs, settings...), certs: certs}
}

func (s server) run(t *testing.T, sql string) {
	t.Helper()
	postgrestest.Run(t, s.port, s.certs, sql)
}

func (s server) admin(t *testing.T) *pgx.Conn {
	t.Helper()
	conn, err := postgrestest.Connect(t.Context(), s.port, s.certs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.WithoutCancel(t.Context())) })
	return conn
}

// role makes a source's role that may read every table of public, and
// signs in as it, as the sink does.
func (s server) role(t *testing.T) *pgx.Conn {
	t.Helper()
	s.run(t, `CREATE ROLE counter LOGIN PASSWORD 'counter'; GRANT SELECT ON ALL TABLES IN SCHEMA public TO counter`)
	checker := cdc.Checker{Guard: cdc.Guard{AllowPrivate: true}}
	conn, err := checker.Connect(t.Context(), cdc.Connection{
		Host: "localhost", Port: s.port, Database: postgrestest.Database, User: "counter", Password: "counter", TLSMode: cdc.VerifyFull, CA: s.certs.CA,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.WithoutCancel(t.Context())) })
	return conn
}

func noRest(context.Context, time.Duration) error { return nil }

func ordinary(name string) cdc.Table { return cdc.Table{Schema: "public", Name: name} }

// counted is a table of the exactness test, whose keys are made from a
// number.
type counted struct {
	name, columns, key string
	// values are the key's values of the number %[1]s, as SQL.
	values string
	after  string
}

var countedTables = []counted{
	{name: "integers", columns: "k bigint", key: "k", values: "%[1]s"},
	{name: "uuids", columns: "k uuid", key: "k", values: "md5(%[1]s::text)::uuid"},
	// German sorts ä beside a and ignores case at first, unlike the bytes.
	{name: "texts", columns: `k text COLLATE "de-x-icu"`, key: "k", values: "(ARRAY['ä','Z','a','z','A','Ö','o'])[1 + %[1]s %% 7] || md5(%[1]s::text)"},
	{name: "pairs", columns: `k int, "K 2" text`, key: `k, "K 2"`, values: "%[1]s %% 50, 'x' || %[1]s"},
	{
		name: "parted", columns: "k bigint, day int", key: "k, day", values: "%[1]s, %[1]s %% 20",
		after: ` PARTITION BY RANGE (day)`,
	},
}

func (c counted) valuesOf(number string) string { return fmt.Sprintf(c.values, number) }

// errTakeBack rolls a savepoint back on purpose.
var errTakeBack = errors.New("take it back")

// write changes random rows in a random transaction with savepoints. One
// that waited for another that waits for it does not commit.
func (c counted) write(ctx context.Context, conn *pgx.Conn, random *rand.Rand) {
	where := "(" + c.key + ") = (" + c.valuesOf("$1::bigint") + ")"
	insert := "INSERT INTO " + c.name + " (" + c.key + ") VALUES (" + c.valuesOf("$1::bigint") + ") ON CONFLICT DO NOTHING"
	remove := "DELETE FROM " + c.name + " WHERE " + where
	move := "UPDATE " + c.name + " SET (" + c.key + ") = ROW(" + c.valuesOf("$2::bigint") + ") WHERE " + where
	change := func(tx pgx.Tx) (err error) {
		number := random.IntN(200000)
		switch random.IntN(3) {
		case 0:
			_, err = tx.Exec(ctx, insert, number)
		case 1:
			_, err = tx.Exec(ctx, remove, number)
		default:
			_, err = tx.Exec(ctx, move, number, random.IntN(200000))
		}
		return err
	}
	_ = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		for range 1 + random.IntN(4) {
			// A savepoint takes back a changed key that exists already, and
			// now and then a change that was fine.
			err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
				if err := change(savepoint); err != nil || random.IntN(5) > 0 {
					return err
				}
				return errTakeBack
			})
			var pgErr *pgconn.PgError
			if err != nil && !errors.Is(err, errTakeBack) && (!errors.As(err, &pgErr) || pgErr.Code != "23505") {
				return err
			}
		}
		return nil
	})
}

func TestCountIsExactUnderWrites(t *testing.T) {
	postgrestest.Require(t)
	for _, image := range []string{postgrestest.OldestSupported, postgrestest.Newest} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()
			s := startServer(t, image, "wal_level=logical")
			var names []string
			for _, table := range countedTables {
				s.run(t, "CREATE TABLE "+table.name+" ("+table.columns+", note text, PRIMARY KEY ("+table.key+"))"+table.after)
				if table.after != "" {
					for day := range 20 {
						s.run(t, fmt.Sprintf("CREATE TABLE %s_%d PARTITION OF %[1]s FOR VALUES FROM (%[2]d) TO (%d)", table.name, day, day+1))
					}
				}
				s.run(t, "INSERT INTO "+table.name+" ("+table.key+") SELECT "+table.valuesOf("g")+" FROM generate_series(0, 199998, 2) g; ANALYZE "+table.name)
				names = append(names, table.name)
			}
			s.run(t, "CREATE PUBLICATION counted FOR TABLE "+strings.Join(names, ", ")+" WITH (publish_via_partition_root = true)")
			s.run(t, "SELECT pg_create_logical_replication_slot('counted', 'pgoutput')")
			source := Source{Conn: s.role(t), sizes: sizes{first: 500, least: 500, most: 3000}, Sleep: func(ctx context.Context, _ time.Duration) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(50 * time.Millisecond):
					return nil
				}
			}}

			var stopped atomic.Bool
			// Most of the writes are to the table being counted.
			var counting atomic.Int64
			var writers sync.WaitGroup
			for i := range uint64(8) {
				conn, random := s.admin(t), rand.New(rand.NewPCG(i, 2))
				writers.Go(func() {
					for !stopped.Load() {
						table := int(counting.Load())
						if random.IntN(5) == 0 {
							table = random.IntN(len(countedTables))
						}
						countedTables[table].write(t.Context(), conn, random)
					}
				})
			}
			defer writers.Wait()
			defer stopped.Store(true)
			counts, shapes := map[string]Count{}, map[string]TableShape{}
			for i, table := range countedTables {
				counting.Store(int64(i))
				shape, err := source.Describe(t.Context(), ordinary(table.name))
				if err != nil {
					t.Fatal(err)
				}
				count, err := source.Count(t.Context(), ordinary(table.name), shape, func(int64) {})
				if err != nil {
					t.Fatal(err)
				}
				shapes["public."+table.name], counts["public."+table.name] = shape, count
			}
			time.Sleep(time.Second)
			stopped.Store(true)
			writers.Wait()

			admin := s.admin(t)
			added, removed := map[string][]Change{}, map[string][]Change{}
			for _, change := range postgrestest.Changes(t, admin, "counted", "counted") {
				add := func(changes map[string][]Change, row map[string]string, delta int64) {
					var key Key
					for _, column := range shapes[change.Table].Key {
						key = append(key, row[column.Name])
					}
					changes[change.Table] = append(changes[change.Table], Change{XID: change.XID, Delta: delta, Key: key})
				}
				if change.Old != nil {
					add(removed, change.Old, -1)
				}
				if change.New != nil && (change.Op == 'I' || change.Old != nil) {
					add(added, change.New, 1)
				}
			}
			for name, count := range counts {
				missed := func(changes []Change) int64 {
					ledger := NewLedger(count, source.Comparer(shapes[name]))
					if err := ledger.Add(t.Context(), changes); err != nil {
						t.Fatal(err)
					}
					return ledger.Missed()
				}
				missedAdded, missedRemoved := missed(added[name]), missed(removed[name])
				var want int64
				if err := admin.QueryRow(t.Context(), "SELECT count(*) FROM "+name).Scan(&want); err != nil {
					t.Fatal(err)
				}
				t.Logf("%s: %d rows in %d pieces, which missed %d of %d rows added and %d of %d removed", name,
					count.Rows(), len(count.Pieces), missedAdded, len(added[name]), -missedRemoved, len(removed[name]))
				if got := count.Rows() + missedAdded + missedRemoved; got != want {
					t.Errorf("%s has %d rows by its pieces and %+d missed, want %d", name, count.Rows(), missedAdded+missedRemoved, want)
				}
				if len(count.Pieces) < 30 || missedAdded < 20 || missedRemoved > -20 {
					t.Errorf("%s: too little was missed to prove anything", name)
				}
			}
		})
	}
}

func TestCountGoesEasyOnTheDatabase(t *testing.T) {
	postgrestest.Require(t)
	s := startServer(t, postgrestest.Newest)
	s.run(t, `CREATE TABLE plain (id bigint PRIMARY KEY); INSERT INTO plain SELECT generate_series(1, 450000); ANALYZE plain;
CREATE TABLE empty (id bigint PRIMARY KEY);
CREATE FUNCTION slowly(bigint) RETURNS bigint LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(0.011); RETURN $1; END';
CREATE TABLE heavy (id bigint PRIMARY KEY); INSERT INTO heavy SELECT generate_series(1, 5000);
ALTER TABLE heavy ENABLE ROW LEVEL SECURITY;`)
	conn, admin := s.role(t), s.admin(t)

	t.Run("rests", func(t *testing.T) {
		var rests []time.Duration
		now := time.Now()
		source := Source{Conn: conn, now: func() time.Time { now = now.Add(20 * time.Millisecond); return now }, Sleep: func(_ context.Context, rest time.Duration) error {
			rests = append(rests, rest)
			var open int
			if err := admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE usename = 'counter' AND (state <> 'idle' OR xact_start IS NOT NULL)`).Scan(&open); err != nil {
				return err
			}
			if open != 0 {
				t.Errorf("the role has %d transactions open between two pieces", open)
			}
			return nil
		}}
		shape, err := source.Describe(t.Context(), ordinary("plain"))
		if err != nil {
			t.Fatal(err)
		}
		if shape.EstimatedRows != 450000 || shape.Partitions != nil || len(shape.Key) != 1 {
			t.Errorf("the table is %+v", shape)
		}
		var progress []int64
		count, err := source.Count(t.Context(), ordinary("plain"), shape, func(rows int64) { progress = append(progress, rows) })
		if err != nil {
			t.Fatal(err)
		}
		if count.Rows() != 450000 || len(rests) != len(count.Pieces)-1 || len(rests) == 0 {
			t.Fatalf("counted %d rows in %d pieces with %d rests", count.Rows(), len(count.Pieces), len(rests))
		}
		for _, rest := range rests {
			if rest != 60*time.Millisecond {
				t.Errorf("rested %s after a piece of 20 ms, want 60 ms", rest)
			}
		}
		if count.Pieces[0].Rows != 10000 {
			t.Errorf("the first piece has %d rows, want 10,000", count.Pieces[0].Rows)
		}
		var total int64
		for i, piece := range count.Pieces {
			total += piece.Rows
			if last := i == len(count.Pieces)-1; !last && (piece.Rows < 1000 || piece.Rows > 100000) || last != (piece.Last == nil) {
				t.Errorf("piece %d of %d has %d rows, and ends at %v", i+1, len(count.Pieces), piece.Rows, piece.Last)
			}
			if progress[i] != total {
				t.Errorf("after piece %d the progress is %d rows, want %d", i+1, progress[i], total)
			}
		}
	})
	t.Run("an empty table", func(t *testing.T) {
		source := Source{Conn: conn, Sleep: noRest}
		shape, err := source.Describe(t.Context(), ordinary("empty"))
		if err != nil {
			t.Fatal(err)
		}
		count, err := source.Count(t.Context(), ordinary("empty"), shape, func(int64) {})
		if err != nil || count.Rows() != 0 || len(count.Pieces) != 1 || count.Pieces[0].Snapshot.Xmax == 0 {
			t.Errorf("an empty table is counted as %+v, %v", count, err)
		}
	})
	t.Run("a database too slow", func(t *testing.T) {
		s.run(t, `CREATE POLICY slow ON heavy FOR SELECT TO counter USING (slowly(id) = id)`)
		source := Source{Conn: conn, Sleep: noRest}
		shape, err := source.Describe(t.Context(), ordinary("heavy"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = source.Count(t.Context(), ordinary("heavy"), shape, func(int64) {})
		var not NotCountable
		if !errors.As(err, &not) || not.Reason != "Postgres took longer than 10 seconds to count 1,000 of the table's rows." {
			t.Errorf("counting failed with %v", err)
		}
	})
}

func TestNextSizeFollowsTheTime(t *testing.T) {
	s := defaultSizes
	for _, c := range []struct {
		size int
		took time.Duration
		want int
	}{
		{10000, 100 * time.Millisecond, 10000},
		{10000, 50 * time.Millisecond, 20000},
		// Never more than twice as large at once, as one piece may have been
		// lucky.
		{10000, time.Millisecond, 20000},
		{10000, 0, 20000},
		{100000, time.Millisecond, 100000},
		{100000, time.Second, 10000},
		{10000, 9 * time.Second, 1000},
	} {
		if got := s.next(c.size, c.took); got != c.want {
			t.Errorf("after %d rows in %s come %d, want %d", c.size, c.took, got, c.want)
		}
	}
}

func TestEveryKeyIsWalkedByItsIndex(t *testing.T) {
	postgrestest.Require(t)
	s := startServer(t, postgrestest.OldestSupported)
	s.run(t, `CREATE DOMAIN sku AS varchar(20);
CREATE TABLE k_int2 (k int2 PRIMARY KEY); CREATE TABLE k_int4 (k int4 PRIMARY KEY); CREATE TABLE k_int8 (k int8 PRIMARY KEY);
CREATE TABLE k_numeric (k numeric(38, 5) PRIMARY KEY); CREATE TABLE k_text (k text COLLATE "de-x-icu" PRIMARY KEY); CREATE TABLE k_varchar (k varchar(30) PRIMARY KEY);
CREATE TABLE k_bpchar (k char(8) PRIMARY KEY); CREATE TABLE k_uuid (k uuid PRIMARY KEY); CREATE TABLE k_date (k date PRIMARY KEY);
CREATE TABLE k_domain (k sku PRIMARY KEY); CREATE TABLE "K two" ("a b" text, b int, PRIMARY KEY (b, "a b"));
INSERT INTO k_int2 SELECT g FROM generate_series(-10000, 10000) g; INSERT INTO k_int4 SELECT g FROM generate_series(-10000, 10000) g; INSERT INTO k_int8 SELECT g FROM generate_series(-10000, 10000) g;
INSERT INTO k_numeric SELECT g / 7.0 FROM generate_series(-10000, 10000) g; INSERT INTO k_text SELECT md5(g::text) FROM generate_series(0, 20000) g; INSERT INTO k_varchar SELECT left(md5(g::text), 30) FROM generate_series(0, 20000) g;
INSERT INTO k_bpchar SELECT g::text FROM generate_series(0, 20000) g; INSERT INTO k_uuid SELECT md5(g::text)::uuid FROM generate_series(0, 20000) g; INSERT INTO k_date SELECT date '2000-01-01' + g FROM generate_series(-9998, 10000) g;
INSERT INTO k_date VALUES ('infinity'), ('-infinity');
INSERT INTO k_domain SELECT g::text FROM generate_series(0, 20000) g; INSERT INTO "K two" SELECT md5(g::text), g % 9 FROM generate_series(0, 20000) g;
ALTER DATABASE app SET datestyle = 'German, DMY'; ALTER DATABASE app SET extra_float_digits = 0;`)
	conn := s.role(t)
	source := Source{Conn: conn, Sleep: noRest, sizes: sizes{first: 1000, least: 1000, most: 1000}}
	tables := []string{"k_int2", "k_int4", "k_int8", "k_numeric", "k_text", "k_varchar", "k_bpchar", "k_uuid", "k_date", "k_domain", "K two"}
	for _, name := range tables {
		shape, err := source.Describe(t.Context(), ordinary(name))
		if err != nil {
			t.Fatal(err)
		}
		count, err := source.Count(t.Context(), ordinary(name), shape, func(int64) {})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if count.Rows() != 20001 || len(count.Pieces) != 21 {
			t.Errorf("%s: %d rows in %d pieces, want 20001 in 21", name, count.Rows(), len(count.Pieces))
		}
		statement, args := pieceQuery(ordinary(name), shape, Range{After: count.Pieces[9].Last}, 1000)
		rows, err := conn.Query(t.Context(), "EXPLAIN "+statement, args...)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		if text := strings.Join(plan, "\n"); !strings.Contains(text, "Index Cond: ") || strings.Contains(text, "Seq Scan") || strings.Count(text, "Sort Key") > 1 {
			t.Errorf("%s is walked by\n%s", name, text)
		}
		some, err := source.Count(t.Context(), ordinary(name), shape, func(int64) {}, Range{To: count.Pieces[1].Last},
			Range{After: count.Pieces[4].Last, To: count.Pieces[5].Last}, Range{After: count.Pieces[17].Last})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		var counted [3]int64
		for _, piece := range some.Pieces {
			counted[piece.Range] += piece.Rows
		}
		if counted != [3]int64{2000, 1000, 2001} || some.Pieces[len(some.Pieces)-1].Last != nil {
			t.Errorf("%s: three ranges have %d rows, want 2000, 1000 and 2001", name, counted)
		}
		if order, ok := OrderOf(shape.Key); ok != (len(shape.Key) == 1 && !slices.Contains([]string{"text", "varchar", "bpchar"}, shape.Key[0].Type)) {
			t.Errorf("%s: the key is ordered: %t", name, ok)
		} else if ok {
			for i := range 19 {
				above, err1 := order.Compare(count.Pieces[i+1].Last[0], count.Pieces[i].Last[0])
				below, err2 := order.Compare(count.Pieces[i].Last[0], count.Pieces[i+1].Last[0])
				same, err3 := order.Compare(count.Pieces[i].Last[0], count.Pieces[i].Last[0])
				if above != 1 || below != -1 || same != 0 || errors.Join(err1, err2, err3) != nil {
					t.Errorf("%s: %v and %v compare as %d, %d and %d, %v", name, count.Pieces[i].Last, count.Pieces[i+1].Last, below, above, same, errors.Join(err1, err2, err3))
				}
			}
		}
		// The bounds rise in the order the comparer compares in.
		var rising []Comparison
		for i := range 19 {
			rising = append(rising, Comparison{Key: count.Pieces[i].Last, Bound: count.Pieces[i+1].Last}, Comparison{Key: count.Pieces[i+1].Last, Bound: count.Pieces[i].Last}, Comparison{Key: count.Pieces[i].Last, Bound: count.Pieces[i].Last})
		}
		answers, err := source.Comparer(shape).AtOrBelow(t.Context(), rising)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if want := slices.Repeat([]bool{true, false, true}, 19); !slices.Equal(answers, want) {
			t.Errorf("%s: the bounds compare as %v, want %v", name, answers, want)
		}
	}
}

// TestCountLeavesOutKeysThatCannotBeWritten: a row whose key has a NaN or an
// infinity never reaches its topic, so it is not missing in the warehouse.
func TestCountLeavesOutKeysThatCannotBeWritten(t *testing.T) {
	postgrestest.Require(t)
	s := startServer(t, postgrestest.OldestSupported)
	s.run(t, `CREATE DOMAIN amount AS numeric;
CREATE TABLE one (k numeric PRIMARY KEY); CREATE TABLE two (id int, k amount, v numeric, PRIMARY KEY (id, k));
INSERT INTO one SELECT generate_series(-10, 10); INSERT INTO one VALUES ('NaN'), ('Infinity'), ('-Infinity');
INSERT INTO two SELECT g, CASE g % 4 WHEN 0 THEN 'NaN' WHEN 1 THEN 'Infinity' WHEN 2 THEN '-Infinity' ELSE g::numeric END, 'NaN' FROM generate_series(1, 4000) g;`)
	source := Source{Conn: s.role(t), Sleep: noRest, sizes: sizes{first: 100, least: 100, most: 100}}
	for name, want := range map[string]int64{"one": 21, "two": 1000} {
		shape, err := source.Describe(t.Context(), ordinary(name))
		if err != nil {
			t.Fatal(err)
		}
		count, err := source.Count(t.Context(), ordinary(name), shape, func(int64) {})
		if err != nil || count.Rows() != want {
			t.Errorf("%s has %d rows, %v, want %d", name, count.Rows(), err, want)
		}
	}
}

func TestDescribeNotesThePartitions(t *testing.T) {
	postgrestest.Require(t)
	for _, image := range []string{postgrestest.OldestSupported, postgrestest.Newest} {
		t.Run(image, func(t *testing.T) {
			t.Parallel()
			s := startServer(t, image)
			s.run(t, `CREATE TABLE parted (id int, day int, PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
CREATE TABLE parted_1 PARTITION OF parted FOR VALUES FROM (1) TO (2); CREATE TABLE parted_2 PARTITION OF parted FOR VALUES FROM (2) TO (3); CREATE TABLE parted_3 PARTITION OF parted FOR VALUES FROM (3) TO (4);
CREATE TABLE apart (id int, day int, PRIMARY KEY (id, day)); CREATE TABLE keyless (id int);
INSERT INTO parted SELECT g, 1 + g % 3 FROM generate_series(1, 300) g; ANALYZE parted`)
			source := Source{Conn: s.role(t), Sleep: noRest}
			describe := func() Partitions {
				t.Helper()
				shape, err := source.Describe(t.Context(), ordinary("parted"))
				if err != nil {
					t.Fatal(err)
				}
				return shape.Partitions
			}
			if shape, err := source.Describe(t.Context(), ordinary("parted")); err != nil || len(shape.Partitions) != 3 || shape.EstimatedRows != 300 {
				t.Errorf("the table is %+v, %v", shape, err)
			}
			for _, c := range []struct {
				sql  string
				want PartitionChange
			}{
				{"INSERT INTO parted VALUES (1000, 1); DELETE FROM parted WHERE id = 1000", PartitionsSame},
				{"CREATE TABLE parted_5 PARTITION OF parted FOR VALUES FROM (5) TO (6)", PartitionsSame},
				{"INSERT INTO parted VALUES (1000, 5)", PartitionsSame},
				{"CREATE TABLE parted_6 (id int, day int, PRIMARY KEY (id, day)); INSERT INTO parted_6 VALUES (1, 6); ALTER TABLE parted ATTACH PARTITION parted_6 FOR VALUES FROM (6) TO (7)", PartitionsAdded},
				{"ALTER TABLE parted ATTACH PARTITION apart FOR VALUES FROM (4) TO (5)", PartitionsChanged},
				{"DROP TABLE parted_1", PartitionsChanged},
				{"ALTER TABLE parted DETACH PARTITION parted_2", PartitionsChanged},
				{"TRUNCATE parted_3", PartitionsChanged},
			} {
				before := describe().Note()
				s.run(t, c.sql)
				if got := describe().Since(before); got != c.want {
					t.Errorf("%s: %d, want %d", c.sql, got, c.want)
				}
			}
			s.run(t, `CREATE TABLE childless (id int PRIMARY KEY) PARTITION BY RANGE (id)`)
			if shape, err := source.Describe(t.Context(), ordinary("childless")); err != nil || shape.Partitions == nil || len(shape.Partitions) != 0 {
				t.Errorf("a table without partitions yet is %+v, %v", shape, err)
			}

			shape, err := source.Describe(t.Context(), ordinary("parted"))
			if err != nil {
				t.Fatal(err)
			}
			source.Sleep = func(context.Context, time.Duration) error { s.run(t, "TRUNCATE parted_3"); return nil }
			source.sizes = sizes{first: 10, least: 10, most: 10}
			s.run(t, `INSERT INTO parted SELECT g, 3 FROM generate_series(1, 30) g`)
			if _, err := source.Count(t.Context(), ordinary("parted"), shape, func(int64) {}); !errors.Is(err, ErrTableChanged) {
				t.Errorf("counting while a partition is truncated gives %v, want %v", err, ErrTableChanged)
			}

			for _, c := range []struct{ name, reason string }{
				{"keyless", "The table has no primary key to count it by."}, {"missing", "The table does not exist in Postgres."},
			} {
				_, err := source.Describe(t.Context(), ordinary(c.name))
				var not NotCountable
				if !errors.As(err, &not) || not.Reason != c.reason {
					t.Errorf("describing %s gives %v, want %q", c.name, err, c.reason)
				}
			}
		})
	}
}
