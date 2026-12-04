package snowflake

import (
	"errors"
	"fmt"
	"strings"

	sf "github.com/snowflakedb/gosnowflake"
)

// More of Snowflake's errors, which the sink meets.
const (
	errorRoleNotGranted         = 390186
	errorWarehouseNotGranted    = 390201
	errorAccessControl          = 3001
	errorNoSuchObject           = 2003
	errorNoActiveWarehouse      = 606
	errorInvalidIdentifier      = 904
	errorNumericNotRecognized   = 100038
	errorTimestampNotRecognized = 100035
)

// Fault is how the sink treats an error of its work in a destination's
// account.
type Fault int

// The faults.
const (
	// Transient is retried, with backoff: the network, Snowflake itself, a
	// lock held too long.
	Transient Fault = iota
	// Customer needs the customer, whose account no longer lets the sink
	// do its work: it stops the destination's tables, which resume once
	// it does.
	Customer
	// TableFault stops the one table: its changes do not fit its warehouse
	// table, as when a column changed in a way Snowflake does not follow.
	TableFault
)

// The kinds of failures, which the sink's metrics count them by
// (docs/metrics-labels.md).
const (
	// KindTransient is a failure tried again: the network, Kafka, the
	// schema registry or Snowflake itself.
	KindTransient = "transient"
	// KindAuthentication is the destination's user no longer signing in:
	// its key, a network policy, or the user disabled or locked.
	KindAuthentication = "authentication"
	// KindAccount is the Snowflake account suspended or ended.
	KindAccount = "account"
	// KindPrivileges is the destination's role no longer having what it
	// needs: the role itself, its warehouse, or privileges on its objects.
	KindPrivileges = "privileges"
	// KindWarehouseSuspended is a resource monitor suspending the
	// warehouse.
	KindWarehouseSuspended = "warehouse_suspended"
	// KindSchemaChange is a table's changes that do not fit its warehouse
	// table, as after a change of its columns Snowflake does not follow.
	KindSchemaChange = "schema_change"
)

// Classify says how the sink treats an error, and why in plain language,
// for a table's status.
func Classify(err error) (Fault, string) {
	fault, _, reason := classify(err)
	return fault, reason
}

// Kind says what kind of failure an error is, one of the Kind constants.
func Kind(err error) string {
	_, kind, _ := classify(err)
	return kind
}

func classify(err error) (Fault, string, string) {
	var snowflake *sf.SnowflakeError
	if !errors.As(err, &snowflake) {
		return Transient, KindTransient, Reason(err)
	}
	switch number := snowflake.Number; {
	case strings.Contains(strings.ToLower(snowflake.Message), "resource monitor"):
		return Customer, KindWarehouseSuspended, "A resource monitor suspended the warehouse, which resumes the tables once it may run again (" + Reason(err) + ")."
	case number == errorJWTInvalid:
		return Customer, KindAuthentication, "Changeport's key no longer signs in as the destination's user: run the setup SQL again."
	case number == errorIPNotAllowed:
		return Customer, KindAuthentication, "A network policy no longer lets Changeport's addresses in: run the setup SQL again (" + Reason(err) + ")."
	case number == errorUserLocked || number == errorUserTempLocked || number == errorUserDisabled:
		return Customer, KindAuthentication, "The destination's user is disabled or locked (" + Reason(err) + ")."
	case number == errorAccountSuspended || number == errorAccountTerminated:
		return Customer, KindAccount, "The Snowflake account is suspended or ended (" + Reason(err) + ")."
	case number == errorRoleNotGranted:
		return Customer, KindPrivileges, "The destination's user no longer has its role: run the setup SQL again."
	case number == errorWarehouseNotGranted || number == errorNoActiveWarehouse:
		return Customer, KindPrivileges, "The destination's role may no longer use its warehouse: run the setup SQL again (" + Reason(err) + ")."
	case number == errorAccessControl || number == errorNoSuchObject:
		return Customer, KindPrivileges, "The destination's role no longer may do what it needs: run the setup SQL again (" + Reason(err) + ")."
	case number == errorAlreadyExists:
		return TableFault, KindPrivileges, "A table of the warehouse table's name exists, owned by a role that does not let the destination's see it: give it to the destination's role, or deliver the source's tables to another schema."
	case number == errorInvalidIdentifier || number == errorNumericNotRecognized || number == errorTimestampNotRecognized,
		strings.HasPrefix(snowflake.SQLState, "22"):
		return TableFault, KindSchemaChange, fmt.Sprintf("The table's changes do not fit its warehouse table (%s).", Reason(err))
	}
	return Transient, KindTransient, Reason(err)
}

// Reason is Snowflake's message of an error, on one line, without the
// error's number and state or the request ID.
func Reason(err error) string { return reason(err) }
