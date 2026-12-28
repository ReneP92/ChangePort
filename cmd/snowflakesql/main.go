// Command snowflakesql prints the SQL the console shows customers for
// setting up or cleaning up a Snowflake destination (internal/snowflake),
// and runs SQL on the Snowflake test account as its test user, so that the
// tests on kind run exactly that SQL as the customer would.
//
// Usage:
//
//	go run ./cmd/snowflakesql -step setup|cleanup -destination warehouse -id x1y2z3 -schema RUN_X \
//	    [-public-key <the destination's status.publicKey>] [-address 203.0.113.7] [-tables ORDERS,CUSTOMERS]
//	go run ./cmd/snowflakesql -step run < statements.sql
//	go run ./cmd/snowflakesql -step quota
//
// The run step signs in with SNOWFLAKE_ACCOUNT, SNOWFLAKE_TEST_USER and
// SNOWFLAKE_TEST_PRIVATE_KEY (README.md, Snowflake), runs each statement of
// its input in turn, a statement ending with a semicolon at the end of a
// line, and prints the last one's rows, a line each, their columns
// separated by tabs. The quota step, which the tests that use the account
// run first, fails unless its resource monitor caps its credits as its
// trial, or the end of it, allows (quota.go).
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"

	sf "github.com/snowflakedb/gosnowflake"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// The test account's database and warehouse (hack/snowflake-test-account.sql).
const (
	testDatabase  = "CHANGEPORT_TEST"
	testWarehouse = "CHANGEPORT_TEST_WH"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("snowflakesql", flag.ContinueOnError)
	fs.SetOutput(stderr)
	step := fs.String("step", "", "the step: setup or cleanup, which print the SQL, run, or quota")
	destination := fs.String("destination", "", "the destination's name")
	id := fs.String("id", "", "the destination's ID")
	schema := fs.String("schema", "", "the destination's schema in the test account's database")
	publicKey := fs.String("public-key", "", "the public half of the destination's key, from its status, for the setup step")
	address := fs.String("address", "", "the address Changeport signs in from, for the setup step")
	tables := fs.String("tables", "", "the destination's warehouse tables, comma-separated, for the cleanup step")
	if err := fs.Parse(args); err != nil {
		return err
	}
	switch *step {
	case "run":
		return runSQL(ctx, stdin, stdout)
	case "quota":
		return checkQuotaStep(ctx, stdout)
	}
	names, err := snowflake.NamesFor(*destination, *id)
	if err != nil {
		return err
	}
	place := snowflake.Place{Database: testDatabase, Schema: *schema, Warehouse: testWarehouse}
	var script snowflake.Script
	switch *step {
	case "setup":
		key, err := snowflake.ParsePublicKey(*publicKey)
		if err != nil {
			return err
		}
		ip, err := netip.ParseAddr(*address)
		if err != nil {
			return fmt.Errorf("-address: %w", err)
		}
		script, err = snowflake.SetupSQL(names, place, key, []netip.Prefix{netip.PrefixFrom(ip, ip.BitLen())})
		if err != nil {
			return err
		}
	case "cleanup":
		var warehouseTables []string
		if *tables != "" {
			warehouseTables = strings.Split(*tables, ",")
		}
		script, err = snowflake.CleanupSQL(names, place, warehouseTables)
	default:
		return fmt.Errorf("unknown step %q; use setup, cleanup, run or quota", *step)
	}
	if err != nil {
		return err
	}
	_, err = io.WriteString(stdout, script.SQL)
	return err
}

// openTestAccount signs in to the test account as its test user, from the
// environment.
func openTestAccount() (*sql.DB, error) {
	identifier, user, encoded := os.Getenv("SNOWFLAKE_ACCOUNT"), os.Getenv("SNOWFLAKE_TEST_USER"), os.Getenv("SNOWFLAKE_TEST_PRIVATE_KEY")
	if identifier == "" || user == "" || encoded == "" {
		return nil, errors.New("set SNOWFLAKE_ACCOUNT, SNOWFLAKE_TEST_USER and SNOWFLAKE_TEST_PRIVATE_KEY (README.md, Snowflake)")
	}
	pemKey, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("SNOWFLAKE_TEST_PRIVATE_KEY is not base64")
	}
	key, err := snowflake.ParsePrivateKey(pemKey)
	if err != nil {
		return nil, err
	}
	// The errors it returns say it all; the driver would log each again.
	_ = sf.GetLogger().SetLogLevel("fatal")
	return snowflake.Open(snowflake.Account{Identifier: identifier, User: user, Key: key, Database: testDatabase}), nil
}

// runSQL runs each statement of in as the test user and prints the last
// one's rows.
func runSQL(ctx context.Context, in io.Reader, out io.Writer) error {
	db, err := openTestAccount()
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	statements, err := splitStatements(in)
	if err != nil {
		return err
	}
	for i, statement := range statements {
		if i < len(statements)-1 {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				return fmt.Errorf("%s\n%w", statement, err)
			}
			continue
		}
		if err := printRows(ctx, db, statement, out); err != nil {
			return fmt.Errorf("%s\n%w", statement, err)
		}
	}
	return nil
}

// splitStatements splits SQL into statements that end with a semicolon at
// the end of a line, as the console's scripts and a Snowsight worksheet
// have them.
func splitStatements(in io.Reader) ([]string, error) {
	var statements []string
	var statement strings.Builder
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		line := scanner.Text()
		statement.WriteString(line + "\n")
		if strings.HasSuffix(strings.TrimSpace(line), ";") {
			if s := strings.TrimSpace(statement.String()); s != ";" {
				statements = append(statements, s)
			}
			statement.Reset()
		}
	}
	if s := strings.TrimSpace(statement.String()); s != "" {
		statements = append(statements, s)
	}
	return statements, scanner.Err()
}

// printRows runs a query and prints its rows, a line each, with tabs
// between the columns and NULL for a null.
func printRows(ctx context.Context, db *sql.DB, query string, out io.Writer) error {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	values := make([]sql.NullString, len(columns))
	pointers := make([]any, len(columns))
	for i := range values {
		pointers[i] = &values[i]
	}
	w := bufio.NewWriter(out)
	for rows.Next() {
		if err := rows.Scan(pointers...); err != nil {
			return err
		}
		fields := make([]string, len(values))
		for i, value := range values {
			fields[i] = "NULL"
			if value.Valid {
				fields[i] = value.String
			}
		}
		fmt.Fprintln(w, strings.Join(fields, "\t"))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return w.Flush()
}
