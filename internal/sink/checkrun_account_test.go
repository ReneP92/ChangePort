package sink

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/snowflake"
)

func TestADifferenceIsCountedTwice(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		unordered bool
		// backAgain puts the lost row back between the counts.
		backAgain bool
	}{{"a loss", false, false}, {"a loss of a key without ranges", true, false}, {"a first count that was wrong", false, true}} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			db, account := testAccount(t)
			s := newSource(t)
			var rows []change
			for id := int64(1); id <= 95; id++ {
				rows = append(rows, insert(id, "a"))
			}
			s.poll(rows...)
			e := newEngine(s, &reports{})
			e.BatchChanges = 0
			d := notesDestination(account)
			catchUp(t, e, db, d)
			exec(t, db, "CREATE TABLE GONE AS SELECT * FROM NOTES WHERE ID = 12")
			exec(t, db, "DELETE FROM NOTES WHERE ID = 12")

			var log bytes.Buffer
			postgres := &counting{source: s, unordered: test.unordered, after: func() { s.poll(insert(200, "z"), remove(50)) }}
			c := &checker{kafka: s.kafka(), decoder: e.Decoder, postgres: postgres, hold: e.holdTable, logger: slog.New(slog.NewTextHandler(&log, nil))}
			session := openSession(t, db, "NOTES")
			count, err := c.countPostgres(t.Context(), d, d.Tables[0], noProgress)
			if err != nil {
				t.Fatal(err)
			}
			run := &checkRun{checker: c, destination: d, table: d.Tables[0], count: count, resyncs: func() string { return "" }, naming: func(context.Context) error { return nil }}
			if at, _, err := session.Position(t.Context(), "NOTES"); err != nil || run.ready(at) {
				t.Errorf("ready at %+v, %v, before the last changes landed", at, err)
			}
			catchUp(t, e, db, d)
			first, err := run.compare(t.Context(), session)
			if err != nil {
				t.Fatal(err)
			}
			var ranges []rangeDifference
			if !test.unordered {
				ranges = []rangeDifference{{keyRange{"10", "20"}, 10, 9}}
			}
			wantCounts(t, first, 95, 94, ranges...)
			saved := "SELECT COUNT(*), COUNT_IF(ID = 12) FROM " + snowflake.Identifier(notesCounted)
			if got := query(t, db, saved); !first.Saved || got != "95 0" {
				t.Errorf("the saved copy has %s rows and lost ones, want 95, with the one marked deleted, and 0", got)
			}

			if test.backAgain {
				exec(t, db, "INSERT INTO NOTES SELECT * FROM GONE")
			}
			second, err := run.again(t.Context(), first, noProgress)
			if err != nil {
				t.Fatal(err)
			}
			var counted []keyRange
			for _, of := range ranges {
				counted = append(counted, of.keyRange)
			}
			if got := postgres.counts[1]; !slices.Equal(got, counted) {
				t.Errorf("counted %v again, want %v", got, counted)
			}
			catchUp(t, e, db, d)
			confirmed, err := second.compare(t.Context(), session)
			if err != nil {
				t.Fatal(err)
			}
			exists, err := session.exists(t.Context(), notesCounted)
			if err != nil {
				t.Fatal(err)
			}
			mistakes := strings.Count(log.String(), "level=ERROR")
			if test.backAgain {
				wantCounts(t, confirmed, 95, 95)
				if exists || confirmed.Saved || mistakes != 1 {
					t.Errorf("the copy exists: %t, %t, and the log is\n%s", exists, confirmed.Saved, log.String())
				}
				return
			}
			if confirmed.difference() != -1 || len(confirmed.Ranges) != len(ranges) || !exists || !confirmed.Saved || mistakes != 0 {
				t.Errorf("confirmed %+v, and the copy exists: %t", confirmed, exists)
			}
		})
	}
}
