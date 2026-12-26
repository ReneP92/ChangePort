package delivery

import (
	"testing"
	"time"
)

var now = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return now.Add(-d) }

func TestJudge(t *testing.T) {
	lag := func(messages int64, age time.Duration) *Lag { return &Lag{Messages: messages, MeasuredAt: ago(age)} }
	caughtUp := func(age time.Duration) func(*Table) { return func(t *Table) { t.CaughtUpAt = ago(age) } }
	waiting := func(t *Table) { t.Lag = lag(240, 10*time.Second) }
	noLag := func(t *Table) { t.Lag = nil }
	oldLag := func(t *Table) { t.Lag = lag(0, 46*time.Second) }
	sourceBehind := func(t *Table) { t.Source.BehindSince = ago(10 * time.Minute) }
	recovered := func(age time.Duration) func(*Table) { return func(t *Table) { t.Source.RecoveredAt = ago(age) } }
	landing := func(age time.Duration) func(*Table) {
		return func(t *Table) { t.CaughtUpAt, t.LandingSince = time.Time{}, ago(age) }
	}
	for name, c := range map[string]struct {
		changes []func(*Table)
		want    State
	}{
		"everything landed": {nil, UpToDate},
		"changes wait":      {[]func(*Table){waiting}, Waiting},
		"changes wait, caught up at the threshold":     {[]func(*Table){waiting, caughtUp(45 * time.Minute)}, Waiting},
		"changes wait, caught up before the threshold": {[]func(*Table){waiting, caughtUp(46 * time.Minute)}, Late},
		"caught up days ago, nothing waits":            {[]func(*Table){caughtUp(72 * time.Hour)}, UpToDate},
		"caught up before the threshold, no lag":       {[]func(*Table){caughtUp(46 * time.Minute), noLag}, Late},
		"caught up before the threshold, an old lag":   {[]func(*Table){caughtUp(46 * time.Minute), oldLag}, Late},
		"no lag":                       {[]func(*Table){noLag}, Unknown},
		"an old lag":                   {[]func(*Table){oldLag}, Unknown},
		"a slot read long ago":         {[]func(*Table){func(t *Table) { t.Source.CheckedAt = ago(46 * time.Second) }}, Unknown},
		"a slot never read":            {[]func(*Table){func(t *Table) { *t.Source = Source{} }}, Unknown},
		"source behind, nothing waits": {[]func(*Table){sourceBehind}, SourceBehind},
		"source behind, changes wait past the threshold": {[]func(*Table){sourceBehind, waiting, caughtUp(46 * time.Minute)}, Late},
		"never caught up": {[]func(*Table){landing(5 * time.Minute)}, Starting},
		"never caught up past the threshold, no lag":   {[]func(*Table){landing(46 * time.Minute), noLag}, Late},
		"never caught up past the threshold, no waits": {[]func(*Table){landing(46 * time.Minute)}, Late},
		"never caught up, nothing else known":          {[]func(*Table){noLag, func(t *Table) { t.CaughtUpAt = time.Time{} }}, Starting},
		"nothing waits, existing rows to come":         {[]func(*Table){func(t *Table) { t.Loading = true }}, Starting},
		"overdue, existing rows to come":               {[]func(*Table){func(t *Table) { t.Loading = true }, waiting, caughtUp(46 * time.Minute)}, Late},
		"nothing waited before the source recovered":   {[]func(*Table){recovered(5 * time.Second)}, Unknown},
		"nothing waited as the source recovered":       {[]func(*Table){recovered(10 * time.Second)}, Unknown},
		"nothing waits since the source recovered":     {[]func(*Table){recovered(11 * time.Second)}, UpToDate},
		"changes waited before the source recovered":   {[]func(*Table){recovered(5 * time.Second), waiting}, Waiting},
		"overdue, quiet, the source just recovered":    {[]func(*Table){recovered(5 * time.Second), caughtUp(72 * time.Hour)}, Unknown},
		"a custom source, nothing waits":               {[]func(*Table){func(t *Table) { t.Source = nil }}, UpToDate},
	} {
		t.Run(name, func(t *testing.T) {
			table := Table{
				Now: now, Pace: 15 * time.Minute, Threshold: 30 * time.Minute, CaughtUpAt: ago(5 * time.Minute),
				Lag: lag(0, 10*time.Second), Source: &Source{CheckedAt: ago(10 * time.Second)},
			}
			for _, change := range c.changes {
				change(&table)
			}
			if got := Judge(table); got != c.want {
				t.Errorf("Judge() = %s, want %s", got, c.want)
			}
		})
	}
}
