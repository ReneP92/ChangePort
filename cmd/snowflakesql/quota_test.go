package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestQuotaDuringAndAfterTheTrial(t *testing.T) {
	during, after := trialEnds.Add(-time.Hour), trialEnds
	for name, c := range map[string]struct {
		monitor *monitor
		now     time.Time
		want    string
	}{
		"the trial's quota during the trial": {monitor: &monitor{quota: trialQuota, level: "ACCOUNT"}, now: during},
		"the paid quota during the trial":    {monitor: &monitor{quota: paidQuota, level: "ACCOUNT"}, now: during},
		"the paid quota after the trial":     {monitor: &monitor{quota: paidQuota, level: "ACCOUNT"}, now: after},
		"less than the paid quota after it":  {monitor: &monitor{quota: 5, level: "ACCOUNT"}, now: after},
		"the trial's quota after the trial":  {monitor: &monitor{quota: trialQuota, level: "ACCOUNT"}, now: after, want: "SET CREDIT_QUOTA = 20"},
		"more than the trial's quota":        {monitor: &monitor{quota: trialQuota + 1, level: "ACCOUNT"}, now: during, want: "SET CREDIT_QUOTA = 130"},
		"a monitor of warehouses only":       {monitor: &monitor{quota: paidQuota, level: "WAREHOUSE"}, now: after, want: "does not cap the Snowflake test account"},
		"a monitor assigned to nothing":      {monitor: &monitor{quota: paidQuota}, now: after, want: "is not assigned to the Snowflake test account"},
		"no monitor the test role can see":   {now: during, want: "cannot see the resource monitor"},
		"a monitor without a quota":          {monitor: &monitor{quota: -1, level: "ACCOUNT"}, now: during, want: "has no credit quota"},
	} {
		t.Run(name, func(t *testing.T) {
			err := checkQuota(c.monitor, c.now)
			switch {
			case c.want == "" && err != nil:
				t.Errorf("checkQuota: %v", err)
			case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
				t.Errorf("checkQuota: %v, want an error with %q", err, c.want)
			}
		})
	}
}

func TestMonitorFromItsShownRow(t *testing.T) {
	columns := []string{"name", "credit_quota", "used_credits", "level"}
	// LIKE takes _ for any character, so other monitors can be listed too.
	m, err := monitorIn(columns, [][]string{
		{"CHANGEPORT-MONTHLY", "1000.00", "0.00", "ACCOUNT"},
		{"CHANGEPORT_MONTHLY", "130.00", "12.34", "ACCOUNT"},
	})
	if err != nil || m == nil || m.quota != 130 || m.level != "ACCOUNT" {
		t.Errorf("monitorIn = %+v, %v, want CHANGEPORT_MONTHLY's quota of 130 for the account", m, err)
	}
	m, err = monitorIn(columns, [][]string{{"CHANGEPORT_MONTHLY", "", "0.00", "ACCOUNT"}})
	if err != nil || m == nil || m.quota != -1 {
		t.Errorf("monitorIn without a quota = %+v, %v, want -1", m, err)
	}
	if m, err := monitorIn(columns, [][]string{{"CHANGEPORT-MONTHLY", "20.00", "0.00", "ACCOUNT"}}); err != nil || m != nil {
		t.Errorf("monitorIn of another monitor = %+v, %v, want none", m, err)
	}
	if _, err := monitorIn([]string{"name"}, [][]string{{"CHANGEPORT_MONTHLY"}}); err == nil {
		t.Error("monitorIn without a credit_quota column: no error")
	}
}

// The setup script sets the quotas and the trial's end that the check
// holds the account to.
func TestTheAccountScriptSetsTheCheckedQuotas(t *testing.T) {
	script, err := os.ReadFile("../../hack/snowflake-test-account.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		fmt.Sprintf("CREDIT_QUOTA = %d ", paidQuota),
		fmt.Sprintf("CREDIT_QUOTA = %d;", trialQuota),
		"SYSDATE() < '" + trialEnds.Format(time.DateOnly) + "'",
		"GRANT MONITOR ON RESOURCE MONITOR " + testMonitor + " TO ROLE CHANGEPORT_TEST;",
	} {
		if !strings.Contains(string(script), want) {
			t.Errorf("hack/snowflake-test-account.sql lacks %q", want)
		}
	}
}
