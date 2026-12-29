package sink

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ReneP92/changeport/internal/cdc"
)

// scheduleTest drives a schedule through a destination's time, in seconds
// since the destination began streaming.
type scheduleTest struct {
	*testing.T
	schedule schedule
	zero     time.Time
}

func newScheduleTest(t *testing.T, names ...string) *scheduleTest {
	s := &scheduleTest{T: t, zero: time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)}
	s.keep(names...)
	return s
}

func (s *scheduleTest) at(seconds float64) time.Time {
	return s.zero.Add(time.Duration(seconds * float64(time.Second)))
}

func (s *scheduleTest) keep(names ...string) {
	tables := make([]cdc.Table, len(names))
	for i, name := range names {
		tables[i] = tableNamed(name)
	}
	s.schedule.keep(tables)
}

// observe has the schedule see where the tables' topics end, and returns
// the tables it finds up to date.
func (s *scheduleTest) observe(seconds float64, ends map[string][]int64) []string {
	byTable := map[cdc.Table][]int64{}
	for name, at := range ends {
		byTable[tableNamed(name)] = at
	}
	return tableNames(s.schedule.observe(byTable, s.at(seconds)))
}

func (s *scheduleTest) finish(seconds float64, name string, o outcome) {
	s.schedule.finished(tableNamed(name), o, s.at(seconds))
}

func (s *scheduleTest) wantDue(seconds float64, want ...string) {
	s.Helper()
	if got := tableNames(s.schedule.due(s.at(seconds))); !slices.Equal(got, want) {
		s.Fatalf("at %g s the tables %q start, want %q", seconds, got, want)
	}
}

func tableNames(tables []cdc.Table) []string {
	var names []string
	for _, table := range tables {
		names = append(names, table.Name)
	}
	return names
}

func toEnd(next ...int64) outcome { return outcome{kind: caughtUp, next: next} }

// startedAndCaughtUp is a schedule of the one table orders that caught up to
// offset 10 a second after it began.
func startedAndCaughtUp(t *testing.T) *scheduleTest {
	s := newScheduleTest(t, "orders")
	s.wantDue(0, "orders")
	s.finish(1, "orders", toEnd(10))
	return s
}

func TestScheduleStartsANewTableAtOnce(t *testing.T) {
	s := newScheduleTest(t, "orders", "customers")
	s.wantDue(0, "orders", "customers")
	s.wantDue(1)
	if got := s.schedule.running(); got != 2 {
		t.Errorf("%d tables run, want 2", got)
	}
	s.finish(2, "orders", toEnd(10))
	s.keep("orders", "customers", "items")
	s.wantDue(3, "items")
}

func TestScheduleLeavesAQuietTableAlone(t *testing.T) {
	s := startedAndCaughtUp(t)
	for second := 2.0; second < 3600; second++ {
		if got := s.observe(second, map[string][]int64{"orders": {10}}); !slices.Equal(got, []string{"orders"}) {
			t.Fatalf("at %g s %q are up to date, want orders", second, got)
		}
		s.wantDue(second)
	}
	if got := s.observe(3600, map[string][]int64{"orders": {11}}); got != nil {
		t.Errorf("%q are up to date with a change waiting", got)
	}
	s.wantDue(3600, "orders")
}

func TestScheduleGathersABusyTablesChanges(t *testing.T) {
	busy := func(t *testing.T, finished float64) *scheduleTest {
		s := newScheduleTest(t, "orders")
		s.wantDue(0, "orders")
		for second := 1.0; second <= finished; second++ {
			s.observe(second, map[string][]int64{"orders": {10 + int64(second)}})
			s.wantDue(second)
		}
		s.finish(finished, "orders", toEnd(10))
		return s
	}
	t.Run("a quick start", func(t *testing.T) {
		s := busy(t, 2)
		s.wantDue(14.9)
		s.wantDue(15, "orders")
	})
	t.Run("one longer than the gathering", func(t *testing.T) {
		busy(t, 19).wantDue(19, "orders")
	})
}

// What was seen before a start finished may be older than what the start
// read to, which is no topic made again.
func TestScheduleIgnoresEndsAStartHasPassed(t *testing.T) {
	s := newScheduleTest(t, "orders")
	s.wantDue(0, "orders")
	s.observe(1, map[string][]int64{"orders": {9}})
	s.finish(2, "orders", toEnd(12))
	s.wantDue(60)
}

func TestScheduleTriesAFailedTableLaterEachTime(t *testing.T) {
	s := newScheduleTest(t, "orders")
	s.wantDue(0, "orders")
	now := 0.0
	for _, wait := range []float64{5, 10, 20, 40, 60, 60} {
		s.finish(now, "orders", outcome{kind: failed})
		s.wantDue(now + wait - 0.1)
		now += wait
		s.wantDue(now, "orders")
	}
	s.finish(now, "orders", toEnd(10))
	now += 20
	s.observe(now, map[string][]int64{"orders": {11}})
	s.wantDue(now, "orders")
	s.finish(now, "orders", outcome{kind: failed})
	s.wantDue(now + 4.9)
	s.wantDue(now+5, "orders")
}

func TestScheduleTriesAStoppedTableEveryFiveMinutes(t *testing.T) {
	stoppedAt1 := func(t *testing.T) *scheduleTest {
		s := newScheduleTest(t, "orders")
		s.wantDue(0, "orders")
		s.finish(1, "orders", outcome{kind: stopped})
		return s
	}
	t.Run("whatever its topic gets", func(t *testing.T) {
		s := stoppedAt1(t)
		if got := s.observe(2, map[string][]int64{"orders": {11}}); got != nil {
			t.Errorf("the stopped %q are up to date", got)
		}
		s.wantDue(300.9)
		s.wantDue(301, "orders")
	})
	t.Run("at once after an admin's fix", func(t *testing.T) {
		s := stoppedAt1(t)
		s.schedule.startNow(tableNamed("orders"))
		s.wantDue(2, "orders")
		s.wantDue(2)
	})
}

func TestScheduleStartsARunningTableAgainOnceItFinished(t *testing.T) {
	s := newScheduleTest(t, "orders")
	s.wantDue(0, "orders")
	s.schedule.startNow(tableNamed("orders"))
	s.wantDue(1)
	s.finish(2, "orders", toEnd(10))
	s.wantDue(2, "orders")
	s.finish(3, "orders", outcome{kind: caughtUp, next: []int64{10}, again: true})
	s.wantDue(3, "orders")
	s.finish(4, "orders", toEnd(10))
	s.wantDue(60)
}

func TestScheduleSeesATopicChange(t *testing.T) {
	for name, ends := range map[string][]int64{"made again": {3}, "partitions added": {10, 0}} {
		t.Run(name, func(t *testing.T) {
			s := startedAndCaughtUp(t)
			s.observe(20, map[string][]int64{"orders": ends})
			s.wantDue(20, "orders")
		})
	}
	t.Run("not there yet", func(t *testing.T) {
		s := newScheduleTest(t, "orders")
		s.wantDue(0, "orders")
		s.finish(1, "orders", toEnd())
		if got := s.observe(20, nil); got != nil {
			t.Errorf("%q without a topic are up to date", got)
		}
		s.wantDue(20)
		s.observe(30, map[string][]int64{"orders": {0}})
		s.wantDue(30, "orders")
	})
}

func TestScheduleStartsTheLongestWaitingFirst(t *testing.T) {
	var all []string
	for i := range 12 {
		all = append(all, fmt.Sprintf("t%02d", i))
	}
	s := newScheduleTest(t, all...)
	for len(s.schedule.due(s.at(0))) > 0 {
		for _, name := range all {
			s.finish(1, name, toEnd(10))
		}
	}
	// t11's change comes first, then t10's, and so on.
	ends := map[string][]int64{}
	for i := range 12 {
		ends[all[11-i]] = []int64{11}
		s.observe(100+float64(i), ends)
	}
	s.wantDue(112, "t11", "t10", "t09", "t08", "t07", "t06", "t05", "t04")
	s.wantDue(113)
	s.finish(113, "t07", toEnd(11))
	s.wantDue(113, "t03")
	s.finish(114, "t11", toEnd(11))
	s.finish(114, "t10", toEnd(11))
	s.wantDue(114, "t02", "t01")
}

func TestScheduleTriesARefusedSignInOnce(t *testing.T) {
	var all []string
	for i := range 200 {
		all = append(all, fmt.Sprintf("t%03d", i))
	}
	s := newScheduleTest(t, all...)
	first := tableNames(s.schedule.due(s.at(0)))
	if len(first) != streamingAtOnce {
		t.Fatalf("%d tables start at first, want %d", len(first), streamingAtOnce)
	}
	for _, name := range first {
		s.finish(1, name, outcome{kind: signInRefused})
		s.wantDue(1)
	}
	s.wantDue(300.9)
	one := s.schedule.due(s.at(301))
	if len(one) != 1 {
		t.Fatalf("%q sign in after 5 minutes, want one", tableNames(one))
	}
	s.wantDue(302)
	s.finish(303, one[0].Name, outcome{kind: signInRefused})
	s.wantDue(602.9)

	// An admin's check tries at once, still with one.
	s.schedule.startNow(tableNamed("t000"), tableNamed("t001"))
	if one = s.schedule.due(s.at(400)); len(one) != 1 {
		t.Fatalf("%q sign in after a check, want one", tableNames(one))
	}
	s.finish(401, one[0].Name, outcome{kind: failed})
	s.wantDue(460.9)
	if one = s.schedule.due(s.at(461)); len(one) != 1 {
		t.Fatalf("%q sign in after one failed for a passing reason, want one", tableNames(one))
	}
	s.finish(462, one[0].Name, toEnd(10))

	// Every table said it stopped, so every one starts to say otherwise.
	started := map[string]bool{one[0].Name: true}
	for {
		batch := tableNames(s.schedule.due(s.at(463)))
		if len(batch) == 0 {
			break
		}
		for _, name := range batch {
			started[name] = true
			s.finish(463, name, toEnd(10))
		}
	}
	if len(started) != 200 {
		t.Errorf("%d tables started once the sign-in worked, want 200", len(started))
	}
}

func TestScheduleForgetsATableTheDestinationNoLongerHas(t *testing.T) {
	s := newScheduleTest(t, "orders", "customers")
	s.wantDue(0, "orders", "customers")
	s.keep("customers")
	if got := s.schedule.running(); got != 2 {
		t.Errorf("%d tables run, want 2 until the removed one finishes", got)
	}
	// Back before its start finished, it does not run twice at once.
	s.keep("customers", "orders")
	s.wantDue(1)
	s.keep("customers")
	s.finish(2, "orders", outcome{kind: failed})
	s.finish(2, "customers", toEnd(10))
	if got := s.schedule.running(); got != 0 {
		t.Errorf("%d tables run, want none", got)
	}
	s.wantDue(3600)
	s.finish(3601, "orders", toEnd(10))
	s.keep("customers", "orders")
	s.wantDue(3602, "orders")
}

// A start signed in before the account refused another says nothing of
// whether the next sign-in works.
func TestScheduleStaysRefusedWhenAnEarlierStartEndsWell(t *testing.T) {
	s := newScheduleTest(t, "orders", "customers", "items")
	s.wantDue(0, "orders", "customers", "items")
	s.finish(1, "orders", outcome{kind: signInRefused})
	s.finish(2, "customers", toEnd(10))
	s.finish(3, "items", outcome{kind: failed})
	s.wantDue(300.9)
	s.wantDue(301, "orders")
	s.finish(302, "orders", toEnd(10))
	s.wantDue(302, "customers", "items")
}

// A topic made again can be as long as the old one was before its table's
// next start.
func TestATopicThatStartsOverStartsItsTable(t *testing.T) {
	orders, now := tableNamed("orders"), time.Now()
	s := schedule{}
	s.keep([]cdc.Table{orders})
	s.due(now)
	s.finished(orders, toEnd(5), now)
	s.observe(map[cdc.Table][]int64{orders: {0}}, now.Add(time.Second))
	if upToDate := s.observe(map[cdc.Table][]int64{orders: {5}}, now.Add(2*time.Second)); len(upToDate) > 0 {
		t.Error("the table was found up to date with a topic it has not read")
	}
	if due := s.due(now.Add(gatherFor)); len(due) != 1 {
		t.Errorf("%v starts, want the table", due)
	}
}

func TestATableWaitingForItsResyncIsNotUpToDate(t *testing.T) {
	orders, now := tableNamed("orders"), time.Now()
	s := schedule{}
	s.keep([]cdc.Table{orders})
	s.due(now)
	copied := toEnd(5)
	copied.copyOnly = true
	s.finished(orders, copied, now)
	if upToDate := s.observe(map[cdc.Table][]int64{orders: {5}}, now.Add(time.Second)); len(upToDate) > 0 {
		t.Error("the table was found up to date, though only its resync's copy is")
	}
	if due := s.due(now.Add(time.Hour)); len(due) > 0 {
		t.Errorf("%v starts with nothing new", due)
	}
}
