package sink

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/postgrestest"
	"github.com/ReneP92/changeport/internal/rowcount"
)

// TestCountingAPostgresSourcesTable counts a table on a real server, whose
// slot the test confirms in Debezium's place.
func TestCountingAPostgresSourcesTable(t *testing.T) {
	postgrestest.Require(t)
	certs := postgrestest.NewPKI(t)
	port := postgrestest.Start(t, postgrestest.Newest, certs, "wal_level=logical")
	admin, err := postgrestest.Connect(t.Context(), port, certs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close(context.WithoutCancel(t.Context())) })
	run := func(sql string) {
		t.Helper()
		if _, err := admin.Exec(t.Context(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	run(`CREATE TABLE notes (id bigint PRIMARY KEY, note text); INSERT INTO notes SELECT generate_series(1, 25000); ANALYZE notes;
CREATE TABLE texts (id text PRIMARY KEY); CREATE ROLE app_role LOGIN PASSWORD 'secret'; GRANT SELECT ON notes, texts TO app_role;
CREATE PUBLICATION app_publication FOR TABLE notes, texts`)
	run(`SELECT pg_create_logical_replication_slot('app_slot', 'pgoutput')`)
	confirm := func() {
		for _, sql := range []string{"INSERT INTO texts VALUES (gen_random_uuid())", "SELECT pg_replication_slot_advance('app_slot', pg_current_wal_flush_lsn())"} {
			if _, err := admin.Exec(t.Context(), sql); err != nil {
				t.Errorf("%s: %v", sql, err)
			}
		}
	}

	s := newSource(t)
	// Outside transactions, whose markers would have the time of now.
	plain, err := kgo.NewClient(append(s.kafka(), kgo.DefaultProduceTopic(notesTopic))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(plain.Close)
	for _, message := range []struct {
		ago time.Duration
		id  int64
	}{{time.Hour, 1}, {11 * time.Minute, 2}, {9 * time.Minute, 3}, {0, 4}} {
		record := &kgo.Record{Value: []byte{byte(message.id)}, Timestamp: time.Now().Add(-message.ago)}
		if err := plain.ProduceSync(t.Context(), record).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	d := Destination{Name: "notes", Source: "app", Postgres: &SourceDatabase{
		Connection: cdc.Connection{
			Host: "localhost", Port: port, Database: postgrestest.Database, User: "app_role", Password: "secret", TLSMode: cdc.VerifyFull, CA: certs.CA,
		},
		Names: cdc.Names{Role: "app_role", Publication: "app_publication", Slot: "app_slot"},
	}}
	table := DestinationTable{Table: notesTable, Warehouse: "NOTES"}
	noRest := func(context.Context, time.Duration) error { return nil }
	counter := newDatabases(cdc.Checker{Guard: cdc.Guard{AllowPrivate: true}}, s.kafka())
	counter.sleep, counter.passing = noRest, 3*time.Second

	// The topic's ends are read only once the slot has confirmed what the
	// count saw.
	later := func(wait time.Duration, do func()) (done func()) {
		var doing sync.WaitGroup
		doing.Go(func() {
			time.Sleep(wait)
			do()
		})
		return doing.Wait
	}
	run("INSERT INTO texts VALUES ('0')")
	done := later(1500*time.Millisecond, func() {
		s.poll(insert(5, "last"))
		confirm()
	})
	var counted, estimated int64
	count, err := counter.count(t.Context(), d, table, nil, func(rows, of int64) { counted, estimated = rows, of })
	done()
	if err != nil {
		t.Fatal(err)
	}
	// A transaction's marker takes an offset, too.
	if count.count.Rows() != 25000 || counted != 25000 || estimated != 25000 || !slices.Equal(count.from, []int64{2}) || !slices.Equal(count.until, []int64{6}) || count.topicID != s.topicID() {
		t.Errorf("counted %d rows, %d of %d, from %v until %v", count.count.Rows(), counted, estimated, count.from, count.until)
	}
	if len(count.ranges) < 2 || sum(count.rows) != 25000 {
		t.Errorf("the ranges are %v of %v", count.ranges, count.rows)
	}
	run("INSERT INTO texts VALUES ('a')")
	defer later(500*time.Millisecond, confirm)()
	some := []keyRange{{To: "100"}, {"200", "300"}}
	if count, err = counter.count(t.Context(), d, table, some, noProgress); err != nil || !slices.Equal(count.rows, []int64{100, 100}) || !slices.Equal(count.ranges, some) {
		t.Errorf("counted %+v of two ranges, %v", count, err)
	}

	// Texts are compared in the database, by a connection made for it.
	d.Postgres.Connection.Password = "wrong"
	comparer, closeIt := counter.comparer(t.Context(), d, rowcount.TableShape{Key: []rowcount.KeyColumn{{Name: "id", Type: "text", Collation: `pg_catalog."default"`}}})
	_, err = comparer.AtOrBelow(t.Context(), []rowcount.Comparison{{Key: rowcount.Key{"a"}, Bound: rowcount.Key{"B"}}})
	var none noResult
	if !errors.As(err, &none) {
		t.Errorf("comparing with a wrong password gives %v", err)
	}
	d.Postgres.Connection.Password = "secret"
	comparer, closeIt2 := counter.comparer(t.Context(), d, rowcount.TableShape{Key: []rowcount.KeyColumn{{Name: "id", Type: "text", Collation: `pg_catalog."default"`}}})
	if answers, err := comparer.AtOrBelow(t.Context(), []rowcount.Comparison{{Key: rowcount.Key{"a"}, Bound: rowcount.Key{"B"}}, {Key: rowcount.Key{"c"}, Bound: rowcount.Key{"B"}}}); err != nil || !slices.Equal(answers, []bool{true, false}) {
		t.Errorf("a is below B, and c is not: %v, %v", answers, err)
	}
	// Another check's comparisons wait until this one's are done.
	waiting, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	another, closeIt3 := counter.comparer(waiting, d, rowcount.TableShape{Key: []rowcount.KeyColumn{{Name: "id", Type: "text"}}})
	if _, err := another.AtOrBelow(waiting, []rowcount.Comparison{{Key: rowcount.Key{"a"}, Bound: rowcount.Key{"b"}}}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("two checks compare at once: %v", err)
	}
	closeIt()
	closeIt2()
	closeIt3()

	for _, c := range []struct {
		name   string
		change func(d *Destination, counter *databases, table *DestinationTable)
		sql    string
		reason string
	}{
		{"a source that stands still", nil, "INSERT INTO texts VALUES ('b')", "The source did not pass on the table's latest changes within 300ms."},
		{"a password that cannot be read", func(d *Destination, _ *databases, _ *DestinationTable) { d.Postgres.Problem = reasonNoPassword }, "", reasonNoPassword},
		{"a wrong password", func(d *Destination, _ *databases, _ *DestinationTable) { d.Postgres.Connection.Password = "wrong" }, "", "The password of role app_role is wrong"},
		{"a database that does not answer", func(d *Destination, _ *databases, _ *DestinationTable) { d.Postgres.Connection.Port = 1 }, "", "Changeport cannot reach localhost:1"},
		{"a count that takes too long", func(d *Destination, counter *databases, _ *DestinationTable) {
			d.Postgres.Retention = 2 * time.Second
			counter.sleep = func(ctx context.Context, _ time.Duration) error { return sleep(ctx, time.Hour) }
		}, "", "Counting the table in Postgres took longer than 1 second, half of the time the source's topics keep messages."},
		{"row-level security", nil, "ALTER TABLE notes ENABLE ROW LEVEL SECURITY", "Row-level security hides rows of public.notes from app_role, so counting it would miss those rows."},
	} {
		changed, database, counter, table := d, *d.Postgres, *counter, table
		changed.Postgres, counter.passing = &database, 300*time.Millisecond
		if c.change != nil {
			c.change(&changed, &counter, &table)
		}
		if c.sql != "" {
			run(c.sql)
		}
		_, err := counter.count(t.Context(), changed, table, nil, noProgress)
		if none = (noResult{}); !errors.As(err, &none) || !strings.HasPrefix(none.Reason, c.reason) {
			t.Errorf("%s: the count ends with %v, want %q", c.name, err, c.reason)
		}
	}
	run("ALTER TABLE notes DISABLE ROW LEVEL SECURITY")
	s.remake()
	counter.sleep = noRest
	counted = 0
	_, err = counter.count(t.Context(), d, table, nil, func(int64, int64) {
		if counted++; counted == 1 {
			s.remake()
			confirm()
		}
	})
	if !errors.Is(err, tableChanged) {
		t.Errorf("a topic made again gives %v", err)
	}
}

func TestLimitsInWords(t *testing.T) {
	for limit, want := range map[time.Duration]string{
		6 * time.Hour: "6 hours", 30 * time.Minute: "30 minutes", time.Hour: "1 hour", time.Second: "1 second", 90 * time.Minute: "90 minutes",
	} {
		if got := inWords(limit); got != want {
			t.Errorf("%v is %q, want %q", limit, got, want)
		}
	}
}
