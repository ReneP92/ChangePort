package snowflake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	sf "github.com/snowflakedb/gosnowflake"
)

// CheckID names a check of a destination's account.
type CheckID string

// The checks, in the order they run. The warehouse's comes last, as the
// only one that resumes the warehouse, which bills a minute: checks run
// again while they fail cost nothing until everything else passes.
const (
	// Reachable: an account of the identifier answers.
	Reachable CheckID = "reachable"
	// NetworkPolicy: the user's network policy lets Changeport's address
	// sign in.
	NetworkPolicy CheckID = "network_policy"
	// Authentication: Changeport's key signs in as the user.
	Authentication CheckID = "authentication"
	// Role: the user has the destination's role.
	Role CheckID = "role"
	// Schema: the role may use the database and the schema.
	Schema CheckID = "schema"
	// Privileges: the role may create the tables the sink needs in the
	// schema, temporary tables and stages too.
	Privileges CheckID = "privileges"
	// Tables: no table of another role, that the role may see, takes a
	// warehouse table's name.
	Tables CheckID = "tables"
	// Warehouse: the role may use the warehouse, and it runs queries.
	Warehouse CheckID = "warehouse"
)

var allChecks = []CheckID{Reachable, NetworkPolicy, Authentication, Role, Schema, Privileges, Tables, Warehouse}

// Status is a check's outcome.
type Status string

// The outcomes.
const (
	Pass Status = "pass"
	Fail Status = "fail"
	// Skipped did not run, because a check it needs failed.
	Skipped Status = "skipped"
)

// Result is one check's outcome, with a message for the customer that says
// what was found and, when it failed, what to do.
type Result struct {
	Check   CheckID `json:"check"`
	Status  Status  `json:"status"`
	Message string  `json:"message"`
}

// Report is the outcome of the checks, in the order they ran.
type Report struct {
	Results []Result `json:"results"`
}

// OK reports whether every check passed.
func (r Report) OK() bool {
	return !slices.ContainsFunc(r.Results, func(result Result) bool { return result.Status != Pass })
}

// Result returns a check's result, if it ran.
func (r Report) Result(check CheckID) (Result, bool) {
	i := slices.IndexFunc(r.Results, func(result Result) bool { return result.Check == check })
	if i < 0 {
		return Result{}, false
	}
	return r.Results[i], true
}

func (r *Report) add(check CheckID, status Status, format string, args ...any) {
	r.Results = append(r.Results, Result{Check: check, Status: status, Message: fmt.Sprintf(format, args...)})
}

// fail adds a failed check and skips the ones after it, which need it.
func (r *Report) fail(check CheckID, format string, args ...any) {
	r.add(check, Fail, format, args...)
	for _, later := range allChecks[slices.Index(allChecks, check)+1:] {
		r.add(later, Skipped, "Skipped until the check of the %s passes.", strings.ReplaceAll(string(check), "_", " "))
	}
}

// Target is what a destination needs of an account.
type Target struct {
	// Account is how Changeport signs in; its role, warehouse, database and
	// schema are the destination's, and the checks take them on one by one.
	Account Account
	Names   Names
	// Tables are the warehouse tables of the destination's tables.
	Tables []string
}

// Check runs the checks on a destination's account, as the destination's
// user, from the addresses the sink signs in from, so that it finds what
// the sink will. It stops at the first failure, as each check needs the
// ones before it.
func Check(ctx context.Context, target Target) Report {
	var report Report
	account := target.Account
	place := Place{Database: account.Database, Schema: account.Schema, Warehouse: account.Warehouse}
	if err := place.Validate(); err != nil || account.Role == "" {
		report.fail(Reachable, "The destination names no role, or a database, schema or warehouse that is not a Snowflake name.")
		return report
	}
	// Signing in with a role or a warehouse the user may not use fails
	// without saying which, so the session takes them on after.
	bare := account
	bare.Role, bare.Warehouse, bare.Database, bare.Schema = "", "", "", ""
	db := Open(bare)
	defer func() { _ = db.Close() }()
	conn, err := db.Conn(ctx)
	if err != nil {
		signInFailure(&report, account, err)
		return report
	}
	defer func() { _ = conn.Close() }()
	// A cached result needs no warehouse, so the warehouse's query must run.
	if _, err := conn.ExecContext(ctx, "ALTER SESSION SET USE_CACHED_RESULT = FALSE"); err != nil {
		report.fail(Reachable, "Changeport signed in to the account %s, but could not set up its session (%s).", account.Identifier, reason(err))
		return report
	}
	report.add(Reachable, Pass, "The account %s answers.", account.Identifier)
	report.add(NetworkPolicy, Pass, "The user's network policy lets Changeport in.")
	report.add(Authentication, Pass, "Changeport's key signs in as %s.", account.User)

	if _, err := conn.ExecContext(ctx, "USE ROLE "+Identifier(account.Role)); err != nil {
		report.fail(Role, "The user %s does not have the role %s: run the setup SQL, which grants it (%s).", account.User, account.Role, reason(err))
		return report
	}
	report.add(Role, Pass, "The user has the role %s.", account.Role)

	schema := place.schema()
	if _, err := conn.ExecContext(ctx, "USE SCHEMA "+schema); err != nil {
		report.fail(Schema, "The role %s may not use the schema %s.%s, or there is none of that name: run the setup SQL, which creates it and grants it (%s).", account.Role, account.Database, account.Schema, reason(err))
		return report
	}
	report.add(Schema, Pass, "The role %s may use the schema %s.%s.", account.Role, account.Database, account.Schema)

	// Temporary objects, which go with the session, and the offsets table,
	// which the sink creates anyway.
	for _, statement := range []string{
		"CREATE TEMPORARY TABLE " + Identifier(metadataPrefix+"CHECK") + " (ID NUMBER)",
		"CREATE TEMPORARY STAGE " + Identifier(metadataPrefix+"CHECK"),
		CreateOffsetsSQL(schema + "." + Identifier(target.Names.Offsets)),
	} {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			report.fail(Privileges, "The role %s may not create the tables it needs in %s.%s: run the setup SQL, which grants CREATE TABLE on the schema (%s).", account.Role, account.Database, account.Schema, reason(err))
			return report
		}
	}
	report.add(Privileges, Pass, "The role %s may create the tables it needs in %s.%s.", account.Role, account.Database, account.Schema)

	owners, err := tableOwners(ctx, conn)
	if err != nil {
		report.fail(Tables, "Changeport could not list the schema's tables (%s).", reason(err))
		return report
	}
	var taken, grants []string
	for _, table := range target.Tables {
		if owner, ok := owners[table]; ok && owner != account.Role {
			taken = append(taken, fmt.Sprintf("%s, owned by the role %s", table, owner))
			grants = append(grants, fmt.Sprintf("GRANT OWNERSHIP ON TABLE %s.%s TO ROLE %s COPY CURRENT GRANTS;", schema, Identifier(table), Identifier(account.Role)))
		}
	}
	if len(taken) > 0 {
		report.fail(Tables, "Other roles' tables in %s.%s take the names of the destination's: %s. If an earlier destination of this source made them, give them to this one, which resyncs them: %s Otherwise, deliver the source's tables to another schema.",
			account.Database, account.Schema, strings.Join(taken, "; "), strings.Join(grants, " "))
		return report
	}
	report.add(Tables, Pass, "No table the role sees of another role takes the names of the destination's tables.")

	if _, err := conn.ExecContext(ctx, "USE WAREHOUSE "+Identifier(account.Warehouse)); err != nil {
		report.fail(Warehouse, "The role %s may not use the warehouse %s, or there is none of that name: run the setup SQL, which grants it (%s).", account.Role, account.Warehouse, reason(err))
		return report
	}
	// A query that reads a table, which only a running warehouse answers;
	// Snowflake reuses no result of a query that calls RANDOM.
	var count int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM TABLE(GENERATOR(ROWCOUNT => 10)) WHERE RANDOM() IS NOT NULL").Scan(&count); err != nil {
		report.fail(Warehouse, "The warehouse %s does not run queries, as when a resource monitor has suspended it (%s).", account.Warehouse, reason(err))
		return report
	}
	report.add(Warehouse, Pass, "The warehouse %s runs queries.", account.Warehouse)
	return report
}

// Checker runs the checks, for the controller, which tests give another.
type Checker struct{}

// Check runs Check.
func (Checker) Check(ctx context.Context, target Target) Report { return Check(ctx, target) }

// TakenByAnotherRole reports whether creating a warehouse table failed as a
// table of its name exists that the destination's role may not see: Snowflake
// lists such a table to no one without a privilege on it, so the checks
// cannot find it, and the sink stops the table with this reason instead.
func TakenByAnotherRole(err error) bool {
	var snowflake *sf.SnowflakeError
	return errors.As(err, &snowflake) && snowflake.Number == errorAlreadyExists
}

// CreateOffsetsSQL creates a destination's offsets table, of the given
// quoted name: the next offset of each of its tables' topics' partitions,
// by the topic's ID, so that a topic made again under the same name is told
// from the old one, and the offset of the table's latest truncate, before
// which no change lands. A resync's copy has a row too, and a table's row
// says which resync it last had (docs/snowflake.md, Resyncing a table). The
// sink adds a row without a table, its lock, and adds the columns an older
// offsets table lacks (OffsetsColumns).
func CreateOffsetsSQL(name string) string {
	columns := []string{"TABLE_NAME TEXT NOT NULL", "TOPIC TEXT NOT NULL", "TOPIC_ID TEXT NOT NULL", "PARTITION NUMBER(10,0) NOT NULL", "NEXT_OFFSET NUMBER(38,0) NOT NULL"}
	for _, c := range OffsetsColumns {
		columns = append(columns, c.Name+" "+c.Definition)
	}
	return "CREATE TABLE IF NOT EXISTS " + name + " (\n  " + strings.Join(columns, ", ") + ", PRIMARY KEY (TABLE_NAME, PARTITION))"
}

// OffsetsColumns are the offsets table's columns added since the first
// destinations, with their definitions:
//   - TRUNCATED_AT, the offset of the table's latest truncate;
//   - REQUEST, of a table's row the resync it last had, or ResyncStart, and
//     of a copy's row the request its attempt serves;
//   - RESYNC_OF, of a copy's row the warehouse table it replaces;
//   - RESYNC_FROM, the offset a resync started from, -1 once a table's
//     start in place is done;
//   - RESYNC_MERGED, whether a copy merged into its table;
//   - RESYNC_FAILED, why a resync failed;
//   - RESYNCED_AT, when a table's last resync was done.
var OffsetsColumns = []struct{ Name, Definition string }{
	{"TRUNCATED_AT", "NUMBER(38,0) NOT NULL DEFAULT -1"},
	{"REQUEST", "TEXT NOT NULL DEFAULT ''"},
	{"RESYNC_OF", "TEXT NOT NULL DEFAULT ''"},
	{"RESYNC_FROM", "NUMBER(38,0) NOT NULL DEFAULT -1"},
	{"RESYNC_MERGED", "BOOLEAN NOT NULL DEFAULT FALSE"},
	{"RESYNC_FAILED", "TEXT NOT NULL DEFAULT ''"},
	{"RESYNCED_AT", "TIMESTAMP_TZ(6)"},
}

// tableOwners returns the owners of the tables of the session's schema that
// the role may see, by name. SHOW TABLES needs no warehouse.
func tableOwners(ctx context.Context, conn *sql.Conn) (map[string]string, error) {
	rows, err := conn.QueryContext(ctx, "SHOW TABLES IN SCHEMA")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	name, owner := slices.Index(columns, "name"), slices.Index(columns, "owner")
	if name < 0 || owner < 0 {
		return nil, fmt.Errorf("SHOW TABLES has no name or owner among its columns %v", columns)
	}
	owners := map[string]string{}
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}
		owners[values[name].String] = values[owner].String
	}
	return owners, rows.Err()
}

// Snowflake's error numbers.
const (
	errorFailedToAuth      = 261004 // gosnowflake's, with the HTTP status
	errorAlreadyExists     = 3041
	errorJWTInvalid        = 390144
	errorIPNotAllowed      = 390422
	errorUserLocked        = 390102
	errorUserTempLocked    = 390103
	errorUserDisabled      = 390106
	errorAccountSuspended  = 390112
	errorAccountTerminated = 390113
)

// signInFailure reports why signing in failed, as the first check it fails.
func signInFailure(report *Report, account Account, err error) {
	var snowflake *sf.SnowflakeError
	number := 0
	if errors.As(err, &snowflake) {
		number = snowflake.Number
	}
	switch {
	case number == errorFailedToAuth && strings.Contains(err.Error(), "HTTP: 404"):
		report.fail(Reachable, "No Snowflake account answers as %s: check the account identifier, ORGANIZATION-ACCOUNT, under your account's details in Snowsight.", account.Identifier)
	case number == errorAccountSuspended || number == errorAccountTerminated:
		report.fail(Reachable, "The account %s is suspended or ended (%s).", account.Identifier, reason(err))
	case number == errorIPNotAllowed:
		report.add(Reachable, Pass, "The account %s answers.", account.Identifier)
		report.fail(NetworkPolicy, "A network policy does not let Changeport's address in as %s: run the setup SQL, which gives the user a policy that allows Changeport's addresses (%s).", account.User, reason(err))
	case number == errorJWTInvalid:
		report.add(Reachable, Pass, "The account %s answers.", account.Identifier)
		report.add(NetworkPolicy, Pass, "No network policy keeps Changeport out.")
		report.fail(Authentication, "Changeport's key does not sign in as %s: there is no such user, or its public key is not the one in the setup SQL. Run the setup SQL.", account.User)
	case number == errorUserLocked || number == errorUserTempLocked || number == errorUserDisabled:
		report.add(Reachable, Pass, "The account %s answers.", account.Identifier)
		report.add(NetworkPolicy, Pass, "No network policy keeps Changeport out.")
		report.fail(Authentication, "The user %s is disabled or locked (%s).", account.User, reason(err))
	default:
		report.fail(Reachable, "Changeport could not reach the account %s (%s).", account.Identifier, reason(err))
	}
}

// reason is Snowflake's message of an error, for the end of a check's
// message: on one line, without the error's number and state, which start
// it, or the request ID Snowflake adds.
func reason(err error) string {
	message := strings.Join(strings.Fields(err.Error()), " ")
	if prefix := errorPrefix.FindString(message); prefix != "" {
		message = message[len(prefix):]
	}
	message = requestID.ReplaceAllString(message, "")
	return strings.TrimSuffix(strings.TrimSpace(message), ".")
}

var (
	// errorPrefix starts a gosnowflake error, such as "003001 (42501): ",
	// with the query's ID after it in some.
	errorPrefix = regexp.MustCompile(`^\d{6}(?: \([0-9A-Z]{5}\))?: (?:[0-9a-f-]{36}: )?`)
	// requestID is the ID Snowflake ends some messages with.
	requestID = regexp.MustCompile(` \[[0-9a-f-]{36}\]`)
)
