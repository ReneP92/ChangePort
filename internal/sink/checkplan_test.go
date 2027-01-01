package sink

import (
	"slices"
	"strconv"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/rowcount"
)

// planned is a plan's table that may be checked, last checked at a time.
func planned(name string, checkedAt time.Time) *plannedCheck {
	p := &plannedCheck{table: tableNamed(name), checkable: true}
	if !checkedAt.IsZero() {
		p.check.Result, p.check.CheckedAt, p.check.AttemptedAt = v1alpha1.RowCheckMatch, timeOf(checkedAt), timeOf(checkedAt)
	}
	return p
}

func timeOf(at time.Time) *metav1.Time { return &metav1.Time{Time: at} }

var planNoon = time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

func TestWhichTableIsCheckedNext(t *testing.T) {
	ago := func(d time.Duration) time.Time { return planNoon.Add(-d) }
	with := func(p *plannedCheck, change func(*plannedCheck)) *plannedCheck {
		change(p)
		return p
	}
	attempted := func(ago time.Duration, failures int) func(*plannedCheck) {
		return func(p *plannedCheck) {
			p.check.AttemptedAt, p.failures = timeOf(planNoon.Add(-ago)), failures
		}
	}
	for _, c := range []struct {
		name     string
		interval time.Duration
		catchUp  time.Time
		tables   []*plannedCheck
		want     string
	}{
		{"none was checked yet", 0, time.Time{}, []*plannedCheck{planned("a", ago(25*time.Hour)), planned("b", time.Time{})}, "b"},
		{"all were checked within a day", 0, time.Time{}, []*plannedCheck{planned("a", ago(23*time.Hour))}, ""},
		{"the one checked longest ago", 0, time.Time{}, []*plannedCheck{planned("a", ago(25*time.Hour)), planned("b", ago(26*time.Hour)), planned("c", ago(24*time.Hour))}, "b"},
		{"a resync landed since", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(2*time.Hour)), func(p *plannedCheck) { p.resyncedAt = ago(time.Hour) })}, "a"},
		{"one is asked for", 0, time.Time{}, []*plannedCheck{planned("a", ago(30*time.Hour)), with(planned("b", ago(time.Minute)), func(p *plannedCheck) { p.request = "now" })}, "b"},
		{"the one asked for was answered", 0, time.Time{}, []*plannedCheck{with(planned("b", ago(time.Minute)), func(p *plannedCheck) { p.request, p.check.RequestedAt = "now", "now" })}, ""},
		{"one is being counted", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), func(p *plannedCheck) { p.stage = countingRows }), planned("b", time.Time{})}, ""},
		{"others wait for Snowflake", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), func(p *plannedCheck) { p.stage = waitingToLand }), planned("b", time.Time{})}, "b"},
		{"it may not be checked now", 0, time.Time{}, []*plannedCheck{with(planned("a", time.Time{}), func(p *plannedCheck) { p.checkable, p.request = false, "now" })}, ""},
		{"an attempt failed just now", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), attempted(59*time.Minute, 1))}, ""},
		{"an attempt failed an hour ago", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), attempted(time.Hour, 1))}, "a"},
		{"a first attempt, of a sink before this one", 0, time.Time{}, []*plannedCheck{with(planned("a", time.Time{}), attempted(time.Hour, 0))}, "a"},
		{"an attempt failed before a resync landed", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(2*time.Hour)), func(p *plannedCheck) {
			p.check.AttemptedAt, p.failures, p.resyncedAt = timeOf(ago(30*time.Minute)), 1, ago(time.Minute)
		})}, "a"},
		{"the third attempt in a row failed", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), attempted(239*time.Minute, 3))}, ""},
		{"the third failed four hours ago", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(30*time.Hour)), attempted(4*time.Hour, 3))}, "a"},
		{"many attempts failed", 0, time.Time{}, []*plannedCheck{with(planned("a", ago(99*time.Hour)), attempted(24*time.Hour, 80))}, "a"},
		{"at 15 minutes, whenever", 15 * time.Minute, planNoon.Add(time.Minute), []*plannedCheck{with(planned("a", ago(25*time.Hour)), func(p *plannedCheck) { p.took = time.Hour })}, "a"},
		{"at a day's pace, not long before", 24 * time.Hour, planNoon.Add(2 * time.Hour), []*plannedCheck{with(planned("a", ago(22*time.Hour)), func(p *plannedCheck) { p.took = time.Hour })}, ""},
		{"at a day's pace, in time for it", 24 * time.Hour, planNoon.Add(92 * time.Minute), []*plannedCheck{with(planned("a", ago(22*time.Hour)), func(p *plannedCheck) { p.took = time.Hour })}, "a"},
		{"at an hour's pace, before the next day", time.Hour, planNoon.Add(time.Minute), []*plannedCheck{planned("a", ago(22*time.Hour))}, ""},
		{"at a day's pace, the first at once", 24 * time.Hour, planNoon.Add(20 * time.Hour), []*plannedCheck{planned("a", time.Time{})}, "a"},
	} {
		plan := &checkPlan{tables: c.tables, interval: c.interval, catchUp: c.catchUp}
		got := ""
		if table, ok := plan.next(planNoon); ok {
			got = table.Name
		}
		if got != c.want {
			t.Errorf("%s: next is %q, want %q", c.name, got, c.want)
		}
	}
}

func TestWhenSnowflakeIsCounted(t *testing.T) {
	waiting := func(name string, landed, prompt bool) *plannedCheck {
		p := planned(name, planNoon.Add(-25*time.Hour))
		p.stage, p.landed, p.prompt = waitingToLand, landed, prompt
		return p
	}
	for _, c := range []struct {
		name   string
		awake  time.Time
		tables []*plannedCheck
		want   []string
	}{
		{"a table just merged", planNoon.Add(-time.Second), []*plannedCheck{waiting("a", true, false), waiting("b", false, false), waiting("c", true, false)}, []string{"a", "c"}},
		{"nothing merged for hours", planNoon.Add(-5 * time.Hour), []*plannedCheck{waiting("a", true, false), waiting("b", true, true), waiting("c", false, true)}, []string{"b"}},
		{"nothing merged for a day", planNoon.Add(-24 * time.Hour), []*plannedCheck{waiting("a", true, false), waiting("b", true, false)}, []string{"a", "b"}},
		{"nor did others finish counting", planNoon.Add(-24 * time.Hour), []*plannedCheck{waiting("a", true, false), {table: tableNamed("b"), checkable: true, stage: countingRows}}, nil},
		{"nor did others begin", planNoon.Add(-24 * time.Hour), []*plannedCheck{waiting("a", true, false), planned("b", planNoon.Add(-25*time.Hour))}, nil},
	} {
		plan := &checkPlan{tables: c.tables, awakeAt: c.awake}
		var got []string
		for _, table := range plan.compares(planNoon) {
			got = append(got, table.Name)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: it counts %v, want %v", c.name, got, c.want)
		}
	}
}

// A day of a destination without changes, at an engine's ticks.
func TestAQuietDestinationsDays(t *testing.T) {
	plan := &checkPlan{}
	for _, name := range []string{"a", "b", "c", "d"} {
		p := planned(name, planNoon)
		p.landed = true
		plan.tables = append(plan.tables, p)
	}
	plan.awakeAt = planNoon
	var wakes []time.Time
	checked := map[cdc.Table]int{}
	for now := planNoon; now.Before(planNoon.Add(73 * time.Hour)); now = now.Add(time.Minute) {
		for _, p := range plan.tables {
			if p.stage == countingRows {
				p.stage = waitingToLand
			}
		}
		if table, ok := plan.next(now); ok {
			plan.find(table).stage = countingRows
		}
		due := plan.compares(now)
		if len(due) > 0 {
			wakes = append(wakes, now)
			plan.awakeAt = now
		}
		for _, table := range due {
			p := plan.find(table)
			p.stage, p.check.CheckedAt, p.check.AttemptedAt = idleCheck, timeOf(now), timeOf(now)
			checked[table]++
		}
	}
	if len(wakes) != 3 || len(checked) != 4 || checked[tableNamed("d")] != 3 {
		t.Errorf("in three days it woke the warehouse at %v, for %v", wakes, checked)
	}
}

func TestJudge(t *testing.T) {
	at := planNoon
	sets := map[string]rowcount.Partitions{
		"": nil, "A": {{ID: 1}, {ID: 2}}, "B": {{ID: 2}}, "C": {{ID: 3}},
		"A and an unused one": {{ID: 1}, {ID: 2}, {ID: 9, Unused: true}}, "A and another": {{ID: 1}, {ID: 2}, {ID: 9}},
	}
	before, found := at.Add(-24*time.Hour), at.Add(-72*time.Hour)
	result := func(result string, known int64, partitions string) v1alpha1.TableRowCheck {
		r := v1alpha1.TableRowCheck{Result: result, Known: known, Partitions: sets[partitions].Note(), Postgres: 1, Snowflake: 1, CheckedAt: timeOf(before), NotChecked: "why", Running: v1alpha1.RowCheckConfirming, Percent: 3}
		if known != 0 {
			r.KnownSince = timeOf(before)
		}
		if result == v1alpha1.RowCheckDiffers {
			r.FoundAt, r.SavedTable = timeOf(found), "SAVED"
		}
		return r
	}
	resynced := at.Add(-time.Hour)
	for _, c := range []struct {
		name       string
		before     v1alpha1.TableRowCheck
		difference int64
		partitions string
		resynced   time.Time
		want       string
		known      int64
		foundAt    time.Time
	}{
		{"the first matches", v1alpha1.TableRowCheck{}, 0, "A", time.Time{}, v1alpha1.RowCheckMatch, 0, time.Time{}},
		{"the first differs", v1alpha1.TableRowCheck{}, -70, "A", time.Time{}, v1alpha1.RowCheckDiffers, 0, at},
		{"the first differs, and its partitions changed since it was copied", v1alpha1.TableRowCheck{Partitions: sets["A"].Note()}, 300, "B", time.Time{}, v1alpha1.RowCheckKnown, 300, time.Time{}},
		{"rows are lost", result(v1alpha1.RowCheckMatch, 0, "A"), -70, "A", time.Time{}, v1alpha1.RowCheckDiffers, 0, at},
		{"a partition is dropped", result(v1alpha1.RowCheckMatch, 0, "A"), 310_000, "B", time.Time{}, v1alpha1.RowCheckKnown, 310_000, time.Time{}},
		{"a table gets its first partitions", result(v1alpha1.RowCheckMatch, 0, ""), 310_000, "B", time.Time{}, v1alpha1.RowCheckKnown, 310_000, time.Time{}},
		{"the known difference stays", result(v1alpha1.RowCheckKnown, 310_000, "B"), 310_000, "B", time.Time{}, v1alpha1.RowCheckKnown, 310_000, time.Time{}},
		{"the known difference stays while an empty partition goes", result(v1alpha1.RowCheckKnown, 310_000, "B"), 310_000, "C", time.Time{}, v1alpha1.RowCheckKnown, 310_000, time.Time{}},
		{"rows are lost besides", result(v1alpha1.RowCheckKnown, 310_000, "B"), 309_999, "B", time.Time{}, v1alpha1.RowCheckDiffers, 310_000, at},
		{"another partition is dropped", result(v1alpha1.RowCheckKnown, 310_000, "B"), 400_000, "C", time.Time{}, v1alpha1.RowCheckKnown, 400_000, time.Time{}},
		{"a difference stays one though a partition is dropped", result(v1alpha1.RowCheckDiffers, 0, "A"), -70, "B", time.Time{}, v1alpha1.RowCheckDiffers, 0, found},
		{"only the known difference is left", result(v1alpha1.RowCheckDiffers, 310_000, "B"), 310_000, "B", time.Time{}, v1alpha1.RowCheckKnown, 310_000, found},
		{"rows are lost as a partition without rows comes", result(v1alpha1.RowCheckMatch, 0, "A"), -70, "A and an unused one", time.Time{}, v1alpha1.RowCheckDiffers, 0, at},
		{"a partition comes with rows", result(v1alpha1.RowCheckMatch, 0, "A"), -70, "A and another", time.Time{}, v1alpha1.RowCheckKnown, -70, time.Time{}},
		{"rows land twice as a partition comes with rows", result(v1alpha1.RowCheckMatch, 0, "A"), 70, "A and another", time.Time{}, v1alpha1.RowCheckDiffers, 0, at},
		{"a partition comes with rows after one went", result(v1alpha1.RowCheckKnown, 310_000, "A"), 300_000, "A and another", time.Time{}, v1alpha1.RowCheckKnown, 300_000, time.Time{}},
		{"some of an attached partition's rows change or go", result(v1alpha1.RowCheckKnown, -50, "A"), -49, "A", time.Time{}, v1alpha1.RowCheckKnown, -49, time.Time{}},
		{"all of them changed or went", result(v1alpha1.RowCheckKnown, -50, "A"), 0, "A", time.Time{}, v1alpha1.RowCheckMatch, 0, time.Time{}},
		{"rows are lost besides an attached partition's", result(v1alpha1.RowCheckKnown, -50, "A"), -51, "A", time.Time{}, v1alpha1.RowCheckDiffers, -50, at},
		{"rows land twice besides an attached partition's", result(v1alpha1.RowCheckKnown, -50, "A"), 1, "A", time.Time{}, v1alpha1.RowCheckDiffers, -50, at},
		{"a difference stays one though it shrinks", result(v1alpha1.RowCheckDiffers, -50, "A"), -49, "A", time.Time{}, v1alpha1.RowCheckDiffers, -50, found},
		{"a difference is gone", result(v1alpha1.RowCheckDiffers, 0, "A"), 0, "A", time.Time{}, v1alpha1.RowCheckMatch, 0, found},
		{"a known one is gone", result(v1alpha1.RowCheckKnown, 310_000, "B"), 0, "B", time.Time{}, v1alpha1.RowCheckMatch, 0, time.Time{}},
		{"a resync ends a known one", result(v1alpha1.RowCheckKnown, 310_000, "B"), 0, "B", resynced, v1alpha1.RowCheckMatch, 0, time.Time{}},
		{"a resync that lost rows", result(v1alpha1.RowCheckKnown, 310_000, "B"), -5, "B", resynced, v1alpha1.RowCheckDiffers, 0, at},
		{"a resync that left as many as were known", result(v1alpha1.RowCheckKnown, 5, "B"), 5, "B", resynced, v1alpha1.RowCheckDiffers, 0, at},
		{"a resync that lost rows again", result(v1alpha1.RowCheckDiffers, 0, "B"), -5, "B", resynced, v1alpha1.RowCheckDiffers, 0, at},
		{"a resync before the last check", result(v1alpha1.RowCheckDiffers, 0, "B"), -5, "B", found, v1alpha1.RowCheckDiffers, 0, found},
	} {
		got := judge(c.before, comparison{Postgres: 1_000_000, Snowflake: 1_000_000 + c.difference, At: at}, sets[c.partitions], c.resynced)
		if got.Result != c.want || got.Known != c.known || (got.KnownSince != nil) != (c.known != 0) || got.Partitions != sets[c.partitions].Note() ||
			got.Postgres != 1_000_000 || got.Snowflake != 1_000_000+c.difference || !got.CheckedAt.Time.Equal(at) {
			t.Errorf("%s: %+v, want %s and a known difference of %d", c.name, got, c.want, c.known)
		}
		if (got.FoundAt == nil) != c.foundAt.IsZero() || got.FoundAt != nil && !got.FoundAt.Time.Equal(c.foundAt) {
			t.Errorf("%s: found at %v, want %v", c.name, got.FoundAt, c.foundAt)
		}
		if got.NotChecked != "" || got.Running != "" || got.Percent != 0 {
			t.Errorf("%s: it still says %+v", c.name, got)
		}
		if matched := got.MatchedAt != nil && got.MatchedAt.Time.Equal(at); matched != (c.difference == 0) {
			t.Errorf("%s: matched at %v", c.name, got.MatchedAt)
		}
	}
}

func TestTheLargestDifferencesAreKept(t *testing.T) {
	var ranges []rangeDifference
	for i := range int64(12) {
		ranges = append(ranges, rangeDifference{keyRange{After: "k"}, 100, 100 + (i+1)*(1-2*(i%2))})
	}
	got := judge(v1alpha1.TableRowCheck{}, comparison{Postgres: 1200, Snowflake: 1194, At: planNoon, Ranges: ranges}, nil, time.Time{}).Ranges
	if len(got) != v1alpha1.MaxRowCheckRanges || got[0].Snowflake != 100-12 || got[9].Snowflake != 103 {
		t.Errorf("kept %+v", got)
	}
}

// At a slow pace, a table that is not counted in time for a catch-up waits
// for the next one, so all those due must be.
func TestEveryTableIsCheckedDailyAtASlowPace(t *testing.T) {
	for _, c := range []struct {
		tables   int
		interval time.Duration
		takes    time.Duration
	}{
		{1, 24 * time.Hour, 30 * time.Second},
		{50, 24 * time.Hour, 30 * time.Second},
		{200, 24 * time.Hour, 30 * time.Second},
		{10, 24 * time.Hour, 31 * time.Minute},
		{200, 6 * time.Hour, 30 * time.Second},
		{20, 6 * time.Hour, 10 * time.Minute},
		{80, time.Hour, 30 * time.Second},
	} {
		plan := &checkPlan{interval: c.interval, catchUp: planNoon.Add(c.interval)}
		ends := map[*plannedCheck]time.Time{}
		for i := range c.tables {
			p := planned(strconv.Itoa(i), planNoon)
			// As the sink has restarted since, it knows only their rows.
			p.check.Postgres = int64(c.takes/time.Second) * 50_000
			plan.tables = append(plan.tables, p)
		}
		var longest time.Duration
		end := planNoon.Add(5 * 24 * time.Hour)
		for now := planNoon; now.Before(end); now = now.Add(30 * time.Second) {
			for _, p := range plan.tables {
				if p.stage == countingRows && !now.Before(ends[p]) {
					p.stage, p.took = waitingToLand, c.takes
				}
			}
			if !now.Before(plan.catchUp) {
				for _, p := range plan.tables {
					if p.stage == waitingToLand {
						longest = max(longest, now.Sub(p.check.CheckedAt.Time))
						p.stage, p.check.CheckedAt = idleCheck, timeOf(now)
					}
				}
				plan.catchUp = plan.catchUp.Add(c.interval)
			}
			if table, ok := plan.next(now); ok {
				p := plan.find(table)
				p.stage, p.check.AttemptedAt, ends[p] = countingRows, timeOf(now), now.Add(c.takes)
			}
		}
		for _, p := range plan.tables {
			longest = max(longest, end.Sub(p.check.CheckedAt.Time))
		}
		if longest > 24*time.Hour+c.interval/4 {
			t.Errorf("%d tables that take %v each, every %v: one was not checked for %v", c.tables, c.takes, c.interval, longest)
		}
	}
}
