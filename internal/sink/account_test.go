package sink

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	sf "github.com/snowflakedb/gosnowflake"

	"github.com/ReneP92/changeport/internal/snowflake"
)

// accountTests is how many tests run at once with the test account. They
// mostly wait for Snowflake, and one per processor, as is Go's default, takes
// CI's four longer than a package's tests may.
const accountTests = "12"

func TestMain(m *testing.M) {
	_ = sf.GetLogger().SetLogLevel("error")
	flag.Parse()
	if os.Getenv("SNOWFLAKE_ACCOUNT") != "" {
		if err := flag.Set("test.parallel", accountTests); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

// testDatabase is the test account's database, where each run makes a
// schema of its own (hack/snowflake-test-account.sql). internal/snowflake's
// tests drop the RUN_ schemas of runs that crashed, these too.
const testDatabase = "CHANGEPORT_TEST"

// testAccount opens the Snowflake test account in a schema of this run's
// own, dropped when the test ends, and returns how to open it again. Without
// the account in the environment, it skips.
func testAccount(t *testing.T) (*sql.DB, snowflake.Account) {
	t.Helper()
	identifier, user, key := os.Getenv("SNOWFLAKE_ACCOUNT"), os.Getenv("SNOWFLAKE_TEST_USER"), os.Getenv("SNOWFLAKE_TEST_PRIVATE_KEY")
	if identifier == "" || user == "" || key == "" {
		t.Skip("no Snowflake test account: set SNOWFLAKE_ACCOUNT, SNOWFLAKE_TEST_USER and SNOWFLAKE_TEST_PRIVATE_KEY (README.md, Snowflake)")
	}
	pemKey, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		t.Fatalf("SNOWFLAKE_TEST_PRIVATE_KEY is not base64: %v", err)
	}
	rsaKey, err := snowflake.ParsePrivateKey(pemKey)
	if err != nil {
		t.Fatal(err)
	}
	account := snowflake.Account{Identifier: identifier, User: user, Key: rsaKey, Database: testDatabase}
	db := snowflake.Open(account)
	defer func() { _ = db.Close() }()
	random := make([]byte, 2)
	_, _ = rand.Read(random)
	account.Schema = fmt.Sprintf("RUN_%s_%s", strings.ToUpper(strconv.FormatInt(time.Now().Unix(), 36)), strings.ToUpper(hex.EncodeToString(random)))
	if _, err := db.ExecContext(t.Context(), "CREATE SCHEMA "+testDatabase+"."+account.Schema); err != nil {
		t.Fatalf("create the run's schema: %v", err)
	}
	t.Cleanup(func() {
		drop := snowflake.Open(account)
		defer func() { _ = drop.Close() }()
		if _, err := drop.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+testDatabase+"."+account.Schema); err != nil {
			t.Errorf("drop the run's schema: %v", err)
		}
	})
	inSchema := snowflake.Open(account)
	t.Cleanup(func() { _ = inSchema.Close() })
	return inSchema, account
}

// testNames are the names of a test destination, whose offsets tables the
// tests use.
var testNames = func() snowflake.Names {
	names, err := snowflake.NamesFor("run", "sink01")
	if err != nil {
		panic(err)
	}
	return names
}()

// query returns a query's rows, each as its columns' texts joined by
// spaces, with <null> for null, one line per row.
func query(t *testing.T, db *sql.DB, statement string, args ...any) string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), statement, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for rows.Next() {
		values := make([]sql.NullString, len(columns))
		pointers := make([]any, len(columns))
		for i := range values {
			pointers[i] = &values[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		fields := make([]string, len(values))
		for i, v := range values {
			fields[i] = v.String
			if !v.Valid {
				fields[i] = "<null>"
			}
		}
		lines = append(lines, strings.Join(fields, " "))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

// onePartition is a position in the topic topic-1 of one partition, as a
// Postgres source's.
func onePartition(topic string, next, truncatedAt int64) Position {
	return Position{Topic: topic, TopicID: "topic-1", Partitions: []PartitionPosition{{Next: next, TruncatedAt: truncatedAt}}}
}

// only is the position's one partition's, or none's if it has none.
func (p Position) only() PartitionPosition {
	if len(p.Partitions) == 0 {
		return PartitionPosition{}
	}
	return p.Partitions[0]
}
