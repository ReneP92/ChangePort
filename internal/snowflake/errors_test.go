package snowflake

import (
	"errors"
	"fmt"
	"testing"

	sf "github.com/snowflakedb/gosnowflake"
)

func TestEachFailureHasItsFaultAndKind(t *testing.T) {
	for _, c := range []struct {
		name  string
		err   error
		fault Fault
		kind  string
	}{
		{"the network", errors.New("dial tcp: i/o timeout"), Transient, KindTransient},
		{"Snowflake itself", &sf.SnowflakeError{Number: 100132, Message: "JavaScript execution error"}, Transient, KindTransient},
		{"a resource monitor", &sf.SnowflakeError{Number: 0, Message: "Warehouse 'WH' cannot be resumed because resource monitor 'CAP' has exceeded its quota."}, Customer, KindWarehouseSuspended},
		{"the key", &sf.SnowflakeError{Number: errorJWTInvalid}, Customer, KindAuthentication},
		{"a network policy", &sf.SnowflakeError{Number: errorIPNotAllowed}, Customer, KindAuthentication},
		{"a locked user", fmt.Errorf("open: %w", &sf.SnowflakeError{Number: errorUserLocked}), Customer, KindAuthentication},
		{"a suspended account", &sf.SnowflakeError{Number: errorAccountSuspended}, Customer, KindAccount},
		{"the role", &sf.SnowflakeError{Number: errorRoleNotGranted}, Customer, KindPrivileges},
		{"the warehouse's grant", &sf.SnowflakeError{Number: errorNoActiveWarehouse}, Customer, KindPrivileges},
		{"a privilege", &sf.SnowflakeError{Number: errorAccessControl}, Customer, KindPrivileges},
		{"another role's table", &sf.SnowflakeError{Number: errorAlreadyExists}, TableFault, KindPrivileges},
		{"a value that does not fit", &sf.SnowflakeError{Number: errorNumericNotRecognized}, TableFault, KindSchemaChange},
		{"a data exception", &sf.SnowflakeError{Number: 100071, SQLState: "22000"}, TableFault, KindSchemaChange},
	} {
		fault, reason := Classify(c.err)
		if fault != c.fault || Kind(c.err) != c.kind || reason == "" {
			t.Errorf("%s: %v, %q, %q, want %v, %q", c.name, fault, Kind(c.err), reason, c.fault, c.kind)
		}
	}
}
