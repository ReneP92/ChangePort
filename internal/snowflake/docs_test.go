package snowflake

import (
	"bufio"
	"net/netip"
	"os"
	"strings"
	"testing"
)

// docs is the customer docs' Snowflake page, whose SQL these tests check.
const docs = "../../site/content/docs/snowflake.md"

// docsSQL returns the first SQL block under a heading of the docs' page.
func docsSQL(t *testing.T, heading string) string {
	t.Helper()
	file, err := os.Open(docs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = file.Close() }()
	var block strings.Builder
	under, in := false, false
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "#"):
			under = strings.TrimSpace(strings.TrimLeft(line, "#")) == heading
		case under && !in && line == "```sql":
			in = true
		case in && line == "```":
			return block.String()
		case in:
			block.WriteString(line + "\n")
		}
	}
	t.Fatalf("%s has no SQL under %q", docs, heading)
	return ""
}

// The docs show the setup SQL of an example destination as the console
// does, but for its public key.
func TestTheDocsSetupSQLIsTheConsoles(t *testing.T) {
	key, _, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	public, err := PublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	names, err := NamesFor("analytics", "k7m2p9")
	if err != nil {
		t.Fatal(err)
	}
	place := Place{Database: "ANALYTICS", Schema: "SHOP", Warehouse: "CHANGEPORT_WH"}
	script, err := SetupSQL(names, place, &key.PublicKey, []netip.Prefix{netip.MustParsePrefix("203.0.113.7/32")})
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Replace(script.SQL, public, "<the public key the console shows>", 1)
	if got := docsSQL(t, "The setup SQL"); got != want {
		t.Errorf("%s shows the setup SQL\n%s\nwhere the console shows\n%s", docs, got, want)
	}
}

// The docs' view of a warehouse table's rows that Postgres has now leaves
// out the deleted rows and Changeport's columns.
func TestTheDocsViewHidesDeletedRows(t *testing.T) {
	db, schema := testAccount(t)
	place := testDatabase + "." + schema + "."
	execute(t, db, "CREATE TABLE ORDERS (ID NUMBER(38,0) PRIMARY KEY, AMOUNT NUMBER(10,2), "+
		"_CHANGEPORT_DELETED BOOLEAN, _CHANGEPORT_OFFSET NUMBER(38,0), _CHANGEPORT_CHANGED_AT TIMESTAMP_TZ(6), _CHANGEPORT_SYNCED_AT TIMESTAMP_TZ(6), _CHANGEPORT_PARTITION NUMBER(10,0))")
	execute(t, db, "INSERT INTO ORDERS VALUES (1, 12.50, FALSE, 7, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 0), (2, 3.20, TRUE, 9, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), 0)")
	execute(t, db, strings.ReplaceAll(docsSQL(t, "Hiding deleted rows"), "ANALYTICS.SHOP.", place))
	rows, err := db.QueryContext(t.Context(), "SELECT * FROM "+place+"ORDERS_CURRENT")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(columns, ",") != "ID,AMOUNT" {
		t.Errorf("the view has the columns %v, want ID and AMOUNT", columns)
	}
	var ids []string
	for rows.Next() {
		var id, amount string
		if err := rows.Scan(&id, &amount); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(ids, ",") != "1" {
		t.Errorf("the view holds the orders %v, want 1 alone", ids)
	}
}
