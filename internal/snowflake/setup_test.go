package snowflake

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"net/netip"
	"strings"
	"testing"
)

// The setup SQL and the checks against the test account: the test role
// plays the customer's administrator, which the test account lets it do for
// the users, roles and network policies it creates (README.md, Snowflake).

// testWarehouse is the test account's warehouse.
const testWarehouse = "CHANGEPORT_TEST_WH"

// destination is a destination set up in the test account.
type destination struct {
	names Names
	place Place
	key   *rsa.PrivateKey
	// address is the address the tests sign in from, which the network
	// policy allows.
	address netip.Prefix
}

func (d destination) target(t *testing.T, tables ...string) Target {
	t.Helper()
	account, _, err := testAccountFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return Target{
		Account: Account{
			Identifier: account.Identifier, User: d.names.User, Key: d.key,
			Role: d.names.Role, Warehouse: d.place.Warehouse, Database: d.place.Database, Schema: d.place.Schema,
		},
		Names:  d.names,
		Tables: tables,
	}
}

// setUpDestination runs a new destination's setup SQL in the run's schema,
// and its cleanup SQL when the test ends.
func setUpDestination(t *testing.T, db *sql.DB, schema string) destination {
	t.Helper()
	ctx := t.Context()
	var ip string
	if err := db.QueryRowContext(ctx, "SELECT CURRENT_IP_ADDRESS()").Scan(&ip); err != nil {
		t.Fatal(err)
	}
	names, err := NamesFor(testDestination, NewID())
	if err != nil {
		t.Fatal(err)
	}
	key, _, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	d := destination{
		names:   names,
		place:   Place{Database: testDatabase, Schema: schema, Warehouse: testWarehouse},
		key:     key,
		address: netip.PrefixFrom(netip.MustParseAddr(ip), 32),
	}
	cleanup, err := CleanupSQL(d.names, d.place)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { runScript(t, db, cleanup, context.WithoutCancel(ctx)) })
	setup, err := SetupSQL(d.names, d.place, &key.PublicKey, []netip.Prefix{d.address})
	if err != nil {
		t.Fatal(err)
	}
	runScript(t, db, setup, ctx)
	return d
}

// runScript runs a script's SQL a statement at a time, as a Snowsight
// worksheet does.
func runScript(t *testing.T, db *sql.DB, script Script, ctx context.Context) {
	t.Helper()
	for _, statement := range strings.SplitAfter(script.SQL, ";\n") {
		if statement = strings.TrimSpace(statement); statement != "" {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatalf("%s\n%v", statement, err)
			}
		}
	}
}

func execute(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), statement); err != nil {
		t.Fatalf("%s: %v", statement, err)
	}
}

// expect runs the checks and compares each check's status with the
// expected ones, in order.
func expect(t *testing.T, target Target, want ...Status) Report {
	t.Helper()
	report := Check(t.Context(), target)
	var got []Status
	for _, result := range report.Results {
		got = append(got, result.Status)
		t.Logf("%s %s: %s", result.Check, result.Status, result.Message)
	}
	if strings.Join(statusStrings(got), " ") != strings.Join(statusStrings(want), " ") {
		t.Fatalf("checks %v, want %v", got, want)
	}
	return report
}

func statusStrings(statuses []Status) []string {
	s := make([]string, len(statuses))
	for i, status := range statuses {
		s[i] = string(status)
	}
	return s
}

// passing is the statuses of the checks when the first n pass and the next
// fails, or all eight pass when n is 8.
func passing(n int) []Status {
	statuses := make([]Status, len(allChecks))
	for i := range statuses {
		switch {
		case i < n:
			statuses[i] = Pass
		case i == n:
			statuses[i] = Fail
		default:
			statuses[i] = Skipped
		}
	}
	return statuses
}

func TestTheSetupSQLLetsTheDestinationIn(t *testing.T) {
	db, schema := testAccount(t)
	d := setUpDestination(t, db, schema)
	expect(t, d.target(t, "ORDERS", "CUSTOMERS"), passing(len(allChecks))...)

	// The setup SQL again, as a customer may run it twice, changes nothing.
	setup, err := SetupSQL(d.names, d.place, &d.key.PublicKey, []netip.Prefix{d.address})
	if err != nil {
		t.Fatal(err)
	}
	runScript(t, db, setup, t.Context())
	expect(t, d.target(t), passing(len(allChecks))...)
}

func TestTheChecksSayWhatStopsTheDestination(t *testing.T) {
	db, schema := testAccount(t)
	d := setUpDestination(t, db, schema)
	role, user := Identifier(d.names.Role), Identifier(d.names.User)
	schemaName := d.place.schema()

	t.Run("an account of another identifier", func(t *testing.T) {
		target := d.target(t)
		target.Account.Identifier = "NOSUCHORGANIZATION-NOSUCHACCOUNT"
		expect(t, target, passing(0)...)
	})
	t.Run("a network policy without Changeport's address", func(t *testing.T) {
		other, err := AddressesSQL(d.names, []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32")})
		if err != nil {
			t.Fatal(err)
		}
		runScript(t, db, other, t.Context())
		back, _ := AddressesSQL(d.names, []netip.Prefix{d.address})
		defer runScript(t, db, back, context.WithoutCancel(t.Context()))
		expect(t, d.target(t), passing(1)...)
	})
	t.Run("another key", func(t *testing.T) {
		target := d.target(t)
		other, _, err := GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		target.Account.Key = other
		expect(t, target, passing(2)...)
	})
	t.Run("a new key in the second slot", func(t *testing.T) {
		key, _, err := GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		second, err := NewKeySQL(d.names, SecondKey, &key.PublicKey)
		if err != nil {
			t.Fatal(err)
		}
		runScript(t, db, second, t.Context())
		// Both keys sign in, until the first is removed; then only the new
		// one does.
		target := d.target(t)
		target.Account.Key = key
		expect(t, target, passing(len(allChecks))...)
		expect(t, d.target(t), passing(len(allChecks))...)
		unset, err := OldKeySQL(d.names, FirstKey)
		if err != nil {
			t.Fatal(err)
		}
		runScript(t, db, unset, t.Context())
		defer func() {
			back, _ := NewKeySQL(d.names, FirstKey, &d.key.PublicKey)
			runScript(t, db, back, context.WithoutCancel(t.Context()))
		}()
		expect(t, target, passing(len(allChecks))...)
		expect(t, d.target(t), passing(2)...)
	})
	t.Run("a user without the role", func(t *testing.T) {
		execute(t, db, "REVOKE ROLE "+role+" FROM USER "+user)
		defer execute(t, db, "GRANT ROLE "+role+" TO USER "+user)
		expect(t, d.target(t), passing(3)...)
	})
	t.Run("a role without the warehouse", func(t *testing.T) {
		execute(t, db, "REVOKE USAGE ON WAREHOUSE "+Identifier(testWarehouse)+" FROM ROLE "+role)
		defer execute(t, db, "GRANT USAGE ON WAREHOUSE "+Identifier(testWarehouse)+" TO ROLE "+role)
		expect(t, d.target(t), passing(4)...)
	})
	t.Run("a role without the schema", func(t *testing.T) {
		execute(t, db, "REVOKE USAGE ON SCHEMA "+schemaName+" FROM ROLE "+role)
		defer execute(t, db, "GRANT USAGE ON SCHEMA "+schemaName+" TO ROLE "+role)
		expect(t, d.target(t), passing(5)...)
	})
	t.Run("a role that may not create tables", func(t *testing.T) {
		execute(t, db, "REVOKE CREATE TABLE ON SCHEMA "+schemaName+" FROM ROLE "+role)
		defer execute(t, db, "GRANT CREATE TABLE ON SCHEMA "+schemaName+" TO ROLE "+role)
		expect(t, d.target(t), passing(6)...)
	})
	t.Run("tables of other roles", func(t *testing.T) {
		// One the destination's role may see, and one it may not.
		execute(t, db, "CREATE TABLE "+schemaName+".ORDERS (ID NUMBER)")
		execute(t, db, "CREATE TABLE "+schemaName+".CUSTOMERS (ID NUMBER)")
		execute(t, db, "GRANT SELECT ON TABLE "+schemaName+".CUSTOMERS TO ROLE "+role)
		defer execute(t, db, "DROP TABLE IF EXISTS "+schemaName+".ORDERS")
		defer execute(t, db, "DROP TABLE IF EXISTS "+schemaName+".CUSTOMERS")
		report := expect(t, d.target(t, "ORDERS", "CUSTOMERS", "ITEMS"), passing(7)...)
		result, _ := report.Result(Tables)
		grant := "GRANT OWNERSHIP ON TABLE " + schemaName + `."CUSTOMERS" TO ROLE ` + role + " COPY CURRENT GRANTS;"
		if !strings.Contains(result.Message, "CUSTOMERS, owned by the role CHANGEPORT_TEST") || !strings.Contains(result.Message, grant) || strings.Contains(result.Message, "ORDERS") {
			t.Errorf("the tables check says %q", result.Message)
		}

		// The table it may not see, the sink finds when it creates it.
		own := Open(d.target(t).Account)
		defer func() { _ = own.Close() }()
		_, err := own.ExecContext(t.Context(), "CREATE TABLE IF NOT EXISTS "+schemaName+`."ORDERS" (ID NUMBER)`)
		if !TakenByAnotherRole(err) {
			t.Errorf("creating a table another role hides: %v, want it taken", err)
		}

		// A table an earlier destination left, given to this one as the
		// check says, passes. A role gives a table only to a role it has,
		// as the customer's ACCOUNTADMIN has the destination's through
		// SYSADMIN, so the test role takes it first.
		execute(t, db, "GRANT ROLE "+role+" TO ROLE CHANGEPORT_TEST")
		execute(t, db, grant)
		expect(t, d.target(t, "CUSTOMERS", "ITEMS"), passing(len(allChecks))...)
	})
}
