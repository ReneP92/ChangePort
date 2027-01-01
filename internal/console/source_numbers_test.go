package console

import (
	"context"
	"net/http"
	"reflect"
	"testing"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
)

// leftOut is a column the store has a number left out of.
type leftOut struct{ source, schema, table, column, lost string }

// leftOutMetrics has the numbers sources left out, all at at, and answers the
// other queries as fakeMetrics.
type leftOutMetrics struct {
	fakeMetrics
	columns []leftOut
	at      time.Time
	window  time.Duration
	// hangs makes the store never answer.
	hangs bool
}

func (m *leftOutMetrics) Instant(ctx context.Context, tenant string, q metrics.Query, filter metrics.Filter, at time.Time) ([]metrics.Series, error) {
	if q != metrics.SourceNumbersLeftOut {
		return m.fakeMetrics.Instant(ctx, tenant, q, filter, at)
	}
	if m.hangs {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	m.window = filter.Window
	var out []metrics.Series
	for _, c := range m.columns {
		out = append(out, metrics.Series{
			Labels: map[string]string{"source": c.source, "schema": c.schema, "table": c.table, "column": c.column, "lost": c.lost},
			Points: []metrics.Point{{Time: at, Value: float64(m.at.Unix())}},
		})
	}
	return out, nil
}

// TestASourceNamesTheColumnsWithNumbersLeftOut: a source's page names the
// columns of its tables alone, not those of another source, another schema's
// table of the same name, or a table it no longer has.
func TestASourceNamesTheColumnsWithNumbersLeftOut(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	at := time.Date(2027, 1, 1, 9, 30, 0, 0, time.UTC)
	m := &leftOutMetrics{at: at, columns: []leftOut{
		{"app", "public", "orders", "total", "value"},
		{"app", "public", "orders", "id", "row"},
		{"app", "sales", "orders", "elsewhere", "value"},
		{"app", "public", "removed", "gone", "value"},
		{"other", "public", "customers", "theirs", "value"},
	}}
	f.server.metrics = m
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	_, body, _ := get(t, f.handler, "/api/customer/sources/app", member)
	tables := postgresSource(t, body).Tables
	want := []api.NumbersLeftOut{
		{Column: "id", Lost: api.NumbersLeftOutLostRow, LastAt: at},
		{Column: "total", Lost: api.NumbersLeftOutLostValue, LastAt: at},
	}
	if got := tables[0].NumbersLeftOut; got == nil || !reflect.DeepEqual(*got, want) {
		t.Errorf("orders left out %+v, want %+v", got, want)
	}
	if got := tables[1].NumbersLeftOut; got == nil || len(*got) != 0 {
		t.Errorf("customers left out %+v, want none", got)
	}
	if m.window != numbersLeftOutWindow {
		t.Errorf("asked for the last %s, want %s", m.window, numbersLeftOutWindow)
	}
}

// TestNumbersLeftOutOfOddNames: the worker's management beans quote names,
// which Postgres allows any character in.
func TestNumbersLeftOutOfOddNames(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp(`public.a*b?"c\d`)
	f.server.metrics = &leftOutMetrics{columns: []leftOut{{"app", "public", `a\*b\?\"c\\d`, `what\?`, "value"}}}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	_, body, _ := get(t, f.handler, "/api/customer/sources/app", member)
	got := postgresSource(t, body).Tables[0].NumbersLeftOut
	if got == nil || len(*got) != 1 || (*got)[0].Column != "what?" {
		t.Errorf("left out %+v, want column what?", got)
	}
}

// TestAcknowledgingKeepsTheNumbersLeftOut: the page shows the answer to an
// acknowledgement in the source's place.
func TestAcknowledgingKeepsTheNumbersLeftOut(t *testing.T) {
	f := newFixture(t)
	source := f.sources.addApp("public.orders")
	source.Status.Tables = []v1alpha1.TableStatus{{Schema: "public", Name: "orders", SchemaHistory: v1alpha1.SchemaHistory{
		SchemaChanges: []v1alpha1.SchemaChange{{Part: v1alpha1.SchemaPartValue, Version: 2, Severity: "Caution", Message: "Column total now allows null."}},
	}}}
	f.server.metrics = &leftOutMetrics{columns: []leftOut{{"app", "public", "orders", "total", "value"}}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	for range 2 {
		status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources/app/schema-changes/acknowledge", admin,
			`{"schema":"public","name":"orders","changes":[{"part":"Value","version":2}]}`)
		if status != 200 {
			t.Fatalf("acknowledging = %d %s", status, body)
		}
		if got := postgresSource(t, body).Tables[0].NumbersLeftOut; got == nil || len(*got) != 1 {
			t.Errorf("the acknowledged source left out %+v, want total", got)
		}
	}
}

// TestASourceWithoutTheMetricsStore: the source shows without the numbers it
// left out when the store does not answer, or not in time.
func TestASourceWithoutTheMetricsStore(t *testing.T) {
	for name, store := range map[string]Metrics{"down": &userMetrics{down: true}, "hanging": &leftOutMetrics{hangs: true}} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.sources.addApp("public.orders")
			f.server.metrics = store
			member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
			start := time.Now()
			status, body, _ := get(t, f.handler, "/api/customer/sources/app", member)
			if status != 200 || postgresSource(t, body).Tables[0].NumbersLeftOut != nil {
				t.Errorf("the source without the metrics store = %d %s", status, body)
			}
			if took := time.Since(start); took > 10*time.Second {
				t.Errorf("the source took %s", took)
			}
		})
	}
}
