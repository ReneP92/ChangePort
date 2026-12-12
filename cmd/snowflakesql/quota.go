package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"
)

// The test account's resource monitor caps the credits it uses a month
// (hack/snowflake-test-account.sql): more during its trial, whose free
// usage balance pays for them, than after it, when they are paid for.
const (
	testMonitor = "CHANGEPORT_MONTHLY"
	trialQuota  = 130
	paidQuota   = 20
)

// trialEnds is when the test account's 30-day trial, begun on 27 November
// 2026, ends (README.md, Snowflake).
var trialEnds = time.Date(2026, time.December, 27, 0, 0, 0, 0, time.UTC)

// monitor is a resource monitor as SHOW RESOURCE MONITORS lists it; its
// quota is -1 without one.
type monitor struct {
	quota float64
	level string
}

// checkQuotaStep fails unless the test account's resource monitor caps its
// credits as its trial, or the end of it, allows, and says what it allows.
func checkQuotaStep(ctx context.Context, out io.Writer) error {
	db, err := openTestAccount()
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	m, err := showMonitor(ctx, db)
	if err != nil {
		return err
	}
	now := time.Now()
	if err := checkQuota(m, now); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "The Snowflake test account's resource monitor %s allows %g credits a month, of the %d %s\n",
		testMonitor, m.quota, allowedQuota(now), period(now))
	return err
}

// showMonitor returns the test account's resource monitor, or nil when the
// test role cannot see it.
func showMonitor(ctx context.Context, db *sql.DB) (*monitor, error) {
	rows, err := db.QueryContext(ctx, "SHOW RESOURCE MONITORS LIKE '"+testMonitor+"'")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var shown [][]string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		fields := make([]string, len(values))
		for i, value := range values {
			fields[i] = value.String
		}
		shown = append(shown, fields)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return monitorIn(columns, shown)
}

// monitorIn reads the test account's monitor from the rows of SHOW RESOURCE
// MONITORS, or returns nil without it. LIKE takes the _ of its name for any
// character, so the rows may hold others.
func monitorIn(columns []string, shown [][]string) (*monitor, error) {
	name, quota, level := slices.Index(columns, "name"), slices.Index(columns, "credit_quota"), slices.Index(columns, "level")
	if name < 0 || quota < 0 || level < 0 {
		return nil, fmt.Errorf("SHOW RESOURCE MONITORS has no name, credit_quota or level column: %v", columns)
	}
	i := slices.IndexFunc(shown, func(fields []string) bool { return fields[name] == testMonitor })
	if i < 0 {
		return nil, nil
	}
	fields := shown[i]
	m := &monitor{quota: -1, level: fields[level]}
	if fields[quota] != "" {
		var err error
		if m.quota, err = strconv.ParseFloat(fields[quota], 64); err != nil {
			return nil, fmt.Errorf("the credit quota of %s, %q: %w", testMonitor, fields[quota], err)
		}
	}
	return m, nil
}

// checkQuota fails unless m caps the account's credits at no more than it
// may use a month at now.
func checkQuota(m *monitor, now time.Time) error {
	const rerun = "run hack/snowflake-test-account.sql again in Snowsight as ACCOUNTADMIN (README.md, Snowflake)"
	switch {
	case m == nil:
		return errors.New("the Snowflake test role cannot see the resource monitor " + testMonitor +
			", so nothing shows that the test account's credits are capped: " + rerun)
	case m.level == "":
		return fmt.Errorf("the resource monitor %s is not assigned to the Snowflake test account: %s", testMonitor, rerun)
	case m.level != "ACCOUNT":
		return fmt.Errorf("the resource monitor %s does not cap the Snowflake test account, only %s: %s", testMonitor, m.level, rerun)
	case m.quota < 0:
		return fmt.Errorf("the resource monitor %s has no credit quota, so the Snowflake test account's credits are not capped: %s", testMonitor, rerun)
	}
	if allowed := allowedQuota(now); m.quota > float64(allowed) {
		return fmt.Errorf("the resource monitor %s allows %g credits a month, more than the %d of the Snowflake test account %s: "+
			"run ALTER RESOURCE MONITOR %s SET CREDIT_QUOTA = %d; in Snowsight as ACCOUNTADMIN, or %s",
			testMonitor, m.quota, allowed, period(now), testMonitor, allowed, rerun)
	}
	return nil
}

// allowedQuota is the most credits a month the test account may use at now.
func allowedQuota(now time.Time) int {
	if now.Before(trialEnds) {
		return trialQuota
	}
	return paidQuota
}

// period says when the quota for now applies.
func period(now time.Time) string {
	if now.Before(trialEnds) {
		return "during its trial, until " + trialEnds.Format("2 January 2006")
	}
	return "since its trial ended on " + trialEnds.Format("2 January 2006")
}
