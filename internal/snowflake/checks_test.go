package snowflake

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	sf "github.com/snowflakedb/gosnowflake"
)

func TestSignInFailures(t *testing.T) {
	account := Account{Identifier: "ACME-PROD", User: "CHANGEPORT_SHOP_X1Y2Z3"}
	for _, c := range []struct {
		what string
		err  error
		// fails is the check that fails; the ones before it pass.
		fails CheckID
		says  string
	}{
		{"an account no one has", &sf.SnowflakeError{Number: errorFailedToAuth, Message: "failed to auth for unknown reason. HTTP: %v, URL: %v", MessageArgs: []any{404, "https://acme-prod.snowflakecomputing.com"}}, Reachable, "No Snowflake account answers as ACME-PROD"},
		{"a suspended account", &sf.SnowflakeError{Number: errorAccountSuspended, SQLState: "08004", Message: "Your account is suspended due to lack of payment method."}, Reachable, "is suspended or ended (Your account is suspended due to lack of payment method)"},
		{"an address the policy does not allow", &sf.SnowflakeError{Number: errorIPNotAllowed, SQLState: "08004", Message: "Incoming request with IP/Token 203.0.113.7 is not allowed to access Snowflake. [19fc96c4-cce3-4b8f-8f4a-0e0feb0f8c0c]"}, NetworkPolicy, "(Incoming request with IP/Token 203.0.113.7 is not allowed to access Snowflake)"},
		{"another key", &sf.SnowflakeError{Number: errorJWTInvalid, SQLState: "08004", Message: "JWT token is invalid."}, Authentication, "does not sign in as CHANGEPORT_SHOP_X1Y2Z3"},
		{"a locked user", &sf.SnowflakeError{Number: errorUserLocked, SQLState: "08004", Message: "User temporarily locked."}, Authentication, "is disabled or locked"},
		{"no network", errors.New("dial tcp: lookup acme-prod.snowflakecomputing.com: no such host"), Reachable, "could not reach the account ACME-PROD (dial tcp"},
	} {
		var report Report
		signInFailure(&report, account, c.err)
		failed := -1
		for i, result := range report.Results {
			if result.Check != allChecks[i] {
				t.Fatalf("%s: check %d is %s, want %s", c.what, i, result.Check, allChecks[i])
			}
			if result.Status == Fail {
				failed = i
				if result.Check != c.fails || !strings.Contains(result.Message, c.says) {
					t.Errorf("%s: %s fails with %q, want %s to with %q", c.what, result.Check, result.Message, c.fails, c.says)
				}
			}
		}
		if failed < 0 || len(report.Results) != len(allChecks) || report.OK() {
			t.Errorf("%s: results %+v", c.what, report.Results)
			continue
		}
		for i, result := range report.Results {
			if want := map[bool]Status{true: Pass, false: Skipped}[i < failed]; i != failed && result.Status != want {
				t.Errorf("%s: %s is %s, want %s", c.what, result.Check, result.Status, want)
			}
		}
	}
}

func TestReason(t *testing.T) {
	for err, want := range map[error]string{
		&sf.SnowflakeError{Number: 3001, SQLState: "42501", Message: "SQL access control error:\nInsufficient privileges to operate on schema 'S'."}:                  "SQL access control error: Insufficient privileges to operate on schema 'S'",
		&sf.SnowflakeError{Number: 3001, SQLState: "42501", QueryID: "01c8b4b3-020d-b54a-0000-0035634b40a5", IncludeQueryID: true, Message: "Object does not exist."}: "Object does not exist",
		errors.New("dial tcp: i/o timeout"): "dial tcp: i/o timeout",
	} {
		if got := reason(err); got != want {
			t.Errorf("reason(%q) = %q, want %q", err, got, want)
		}
	}
}

func TestTakenByAnotherRole(t *testing.T) {
	if !TakenByAnotherRole(fmt.Errorf("create: %w", &sf.SnowflakeError{Number: errorAlreadyExists})) {
		t.Error("an existing object is not taken")
	}
	if TakenByAnotherRole(&sf.SnowflakeError{Number: 3001}) || TakenByAnotherRole(errors.New("3041")) {
		t.Error("another error is taken")
	}
}
