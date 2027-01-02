package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
)

// The test account's resource monitor caps the credits it uses a month
// (hack/snowflake-test-account.sql).
const (
	testMonitor  = "CHANGEPORT_MONTHLY"
	monthlyQuota = 100
)

// monitor is a resource monitor as SHOW RESOURCE MONITORS lists it; its
// quota is -1 without one.
type monitor struct {
	quota float64
	level string
}

// checkQuotaStep fails unless the test account's resource monitor caps its
// credits at monthlyQuota or less, and says what it allows.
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
	if err := checkQuota(m); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "The Snowflake test account's resource monitor %s allows %g credits a month, at most %d\n",
		testMonitor, m.quota, monthlyQuota)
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

// checkQuota fails unless m caps the account's credits at monthlyQuota or
// less.
func checkQuota(m *monitor) error {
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
	case m.quota > monthlyQuota:
		return fmt.Errorf("the resource monitor %s allows %g credits a month, more than the Snowflake test account's %d: "+
			"run ALTER RESOURCE MONITOR %s SET CREDIT_QUOTA = %d; in Snowsight as ACCOUNTADMIN, or %s",
			testMonitor, m.quota, monthlyQuota, testMonitor, monthlyQuota, rerun)
	}
	return nil
}
