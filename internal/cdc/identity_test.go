package cdc

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func lacksKey(table, fix string) string {
	return "The replica identity of identity." + table + " lacks a column of the primary key, so Changeport could not tell which rows are deleted. Run " + fix
}

func noIdentity(table, fix string) string {
	return "identity." + table + " has no replica identity, so your database would refuse its updates and deletes once the table is published. Run " + fix
}

func hasGenerated(table, fix string) string {
	return "The replica identity of identity." + table + " has a generated column, so your database would refuse its updates and deletes once the table is published. Run " + fix
}

func set(table, identity string) string {
	return "ALTER TABLE identity." + table + " REPLICA IDENTITY " + identity + ";"
}

func setIndex(table, columns string) string {
	return "CREATE UNIQUE INDEX CONCURRENTLY changeport_identity_N ON identity." + table + " (" + columns + "); " + set(table, "USING INDEX changeport_identity_N")
}

const generatedKey = "Its primary key has a generated column, which Postgres does not publish, so Changeport could not tell its rows apart."

// identityCases are tables of the schema identity, each with a row, and why
// it cannot be synced: before Postgres 18, and from it on.
var identityCases = []struct {
	name, sql, row string
	before18, on18 string
	only18         bool
}{
	{name: "pkey", sql: `CREATE TABLE pkey (id int PRIMARY KEY); ALTER TABLE pkey REPLICA IDENTITY USING INDEX pkey_pkey`, row: `3`},
	{name: "whole", sql: `CREATE TABLE whole (id int PRIMARY KEY, code text); ALTER TABLE whole REPLICA IDENTITY FULL`, row: `3, 'c'`},
	{name: "wider", sql: `CREATE TABLE wider (id int PRIMARY KEY, code text NOT NULL, UNIQUE (code, id)); ALTER TABLE wider REPLICA IDENTITY USING INDEX wider_code_id_key`, row: `3, 'c'`},
	{name: "including", sql: `CREATE TABLE including (id int NOT NULL, at timestamptz NOT NULL, PRIMARY KEY (id) INCLUDE (at));
		CREATE UNIQUE INDEX including_id ON including (id); ALTER TABLE including REPLICA IDENTITY USING INDEX including_id`, row: `3, now()`},
	{name: "above", sql: `CREATE TABLE above (id int PRIMARY KEY) PARTITION BY RANGE (id);
		CREATE TABLE above_1 PARTITION OF above FOR VALUES FROM (0) TO (10); ALTER TABLE above REPLICA IDENTITY NOTHING`, row: `3`},
	{name: "deferrable_whole", sql: `CREATE TABLE deferrable_whole (id int PRIMARY KEY DEFERRABLE); ALTER TABLE deferrable_whole REPLICA IDENTITY FULL`, row: `3`},
	{name: "generated_beside", sql: `CREATE TABLE generated_beside (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) STORED)`, row: `3`},

	{
		name: `"Other Index"`, sql: `CREATE TABLE "Other Index" (id int PRIMARY KEY, code text NOT NULL UNIQUE); ALTER TABLE "Other Index" REPLICA IDENTITY USING INDEX "Other Index_code_key"`, row: `3, 'c'`,
		before18: lacksKey(`"Other Index"`, set(`"Other Index"`, "DEFAULT")), on18: lacksKey(`"Other Index"`, set(`"Other Index"`, "DEFAULT")),
	},
	{
		name: "included", sql: `CREATE TABLE included (id int PRIMARY KEY, code text NOT NULL);
			CREATE UNIQUE INDEX included_code ON included (code) INCLUDE (id); ALTER TABLE included REPLICA IDENTITY USING INDEX included_code`, row: `3, 'c'`,
		before18: lacksKey("included", set("included", "DEFAULT")), on18: lacksKey("included", set("included", "DEFAULT")),
	},
	{
		name: "partly", sql: `CREATE TABLE partly (a int, b int, c int NOT NULL, PRIMARY KEY (a, b), UNIQUE (a, c)); ALTER TABLE partly REPLICA IDENTITY USING INDEX partly_a_c_key`, row: `3, 4, 5`,
		before18: lacksKey("partly", set("partly", "DEFAULT")), on18: lacksKey("partly", set("partly", "DEFAULT")),
	},
	{
		name: "parted", sql: `CREATE TABLE parted (id int, day int, code text NOT NULL, PRIMARY KEY (id, day)) PARTITION BY RANGE (day);
			CREATE TABLE parted_1 PARTITION OF parted FOR VALUES FROM (0) TO (10);
			CREATE TABLE parted_2 PARTITION OF parted FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (day);
			CREATE TABLE parted_2a PARTITION OF parted_2 FOR VALUES FROM (10) TO (15);
			CREATE UNIQUE INDEX parted_2a_code ON parted_2a (code); ALTER TABLE parted_2a REPLICA IDENTITY USING INDEX parted_2a_code`, row: `3, 11, 'c'`,
		before18: lacksKey("parted_2a", set("parted_2a", "DEFAULT")), on18: lacksKey("parted_2a", set("parted_2a", "DEFAULT")),
	},
	{
		name: "unfinished", sql: `CREATE TABLE unfinished (id int NOT NULL, day int NOT NULL, code int NOT NULL) PARTITION BY RANGE (day);
			CREATE TABLE unfinished_1 PARTITION OF unfinished FOR VALUES FROM (0) TO (10);
			ALTER TABLE unfinished_1 ADD PRIMARY KEY (code); ALTER TABLE ONLY unfinished ADD PRIMARY KEY (id, day)`, row: `3, 4, 5`,
		before18: lacksKey("unfinished_1", set("unfinished_1", "FULL")), on18: lacksKey("unfinished_1", set("unfinished_1", "FULL")),
	},
	{
		name: "nothing", sql: `CREATE TABLE nothing (id int PRIMARY KEY); ALTER TABLE nothing REPLICA IDENTITY NOTHING`, row: `3`,
		before18: noIdentity("nothing", set("nothing", "DEFAULT")), on18: noIdentity("nothing", set("nothing", "DEFAULT")),
	},
	{
		name: "several", sql: `CREATE TABLE several (id int PRIMARY KEY) PARTITION BY RANGE (id);
			CREATE TABLE several_1 PARTITION OF several FOR VALUES FROM (0) TO (10);
			CREATE TABLE several_2 PARTITION OF several FOR VALUES FROM (10) TO (20);
			CREATE TABLE several_3 PARTITION OF several FOR VALUES FROM (20) TO (30);
			ALTER TABLE several_2 REPLICA IDENTITY NOTHING; ALTER TABLE several_3 REPLICA IDENTITY NOTHING`, row: `13`,
		before18: noIdentity("several_2", "") + "+1" + set("several_2", "DEFAULT"), on18: noIdentity("several_2", "") + "+1" + set("several_2", "DEFAULT"),
	},
	{
		name: "dropped", sql: `CREATE TABLE dropped (id int PRIMARY KEY, code text NOT NULL); CREATE UNIQUE INDEX dropped_code ON dropped (code);
			ALTER TABLE dropped REPLICA IDENTITY USING INDEX dropped_code; DROP INDEX dropped_code`, row: `3, 'c'`,
		before18: noIdentity("dropped", set("dropped", "DEFAULT")), on18: noIdentity("dropped", set("dropped", "DEFAULT")),
	},
	{
		name: `"deferrable"`, sql: `CREATE TABLE "deferrable" (id int PRIMARY KEY DEFERRABLE)`, row: `3`,
		before18: noIdentity(`"deferrable"`, set(`"deferrable"`, "FULL")), on18: noIdentity(`"deferrable"`, set(`"deferrable"`, "FULL")),
	},
	{
		name: "deferrable_other", sql: `CREATE TABLE deferrable_other (id int PRIMARY KEY DEFERRABLE, code text NOT NULL UNIQUE);
			ALTER TABLE deferrable_other REPLICA IDENTITY USING INDEX deferrable_other_code_key`, row: `3, 'c'`,
		before18: lacksKey("deferrable_other", set("deferrable_other", "FULL")), on18: lacksKey("deferrable_other", set("deferrable_other", "FULL")),
	},
	{
		name: "keyless", sql: `CREATE TABLE keyless (id int NOT NULL) PARTITION BY RANGE (id);
			CREATE TABLE keyless_1 PARTITION OF keyless FOR VALUES FROM (0) TO (10); ALTER TABLE ONLY keyless ADD PRIMARY KEY (id)`, row: `3`,
		before18: noIdentity("keyless_1", set("keyless_1", "FULL")), on18: noIdentity("keyless_1", set("keyless_1", "FULL")),
	},

	{
		name: "generated_whole", sql: `CREATE TABLE generated_whole (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) STORED); ALTER TABLE generated_whole REPLICA IDENTITY FULL`, row: `3`,
		on18: hasGenerated("generated_whole", set("generated_whole", "DEFAULT")),
	},
	{
		name: "generated_virtual", sql: `CREATE TABLE generated_virtual (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) VIRTUAL); ALTER TABLE generated_virtual REPLICA IDENTITY FULL`, row: `3`,
		on18: hasGenerated("generated_virtual", set("generated_virtual", "DEFAULT")), only18: true,
	},
	{
		name: "generated_index", sql: `CREATE TABLE generated_index (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) STORED NOT NULL, UNIQUE (id, g));
			ALTER TABLE generated_index REPLICA IDENTITY USING INDEX generated_index_id_g_key`, row: `3`,
		on18: hasGenerated("generated_index", set("generated_index", "DEFAULT")),
	},
	{
		name: "generated_deferrable", sql: `CREATE TABLE generated_deferrable ("Id" int, b int, g int GENERATED ALWAYS AS (b * 2) STORED, PRIMARY KEY (b, "Id") DEFERRABLE)`, row: `3, 4`,
		before18: noIdentity("generated_deferrable", set("generated_deferrable", "FULL")),
		on18:     noIdentity("generated_deferrable", setIndex("generated_deferrable", `b, "Id"`)),
	},
	{
		name: "generated_partition", sql: `CREATE TABLE generated_partition (id int NOT NULL, code int NOT NULL, g int GENERATED ALWAYS AS (code * 2) STORED NOT NULL) PARTITION BY RANGE (id);
			CREATE TABLE generated_partition_1 PARTITION OF generated_partition FOR VALUES FROM (0) TO (10);
			ALTER TABLE generated_partition_1 ADD PRIMARY KEY (id, g); ALTER TABLE ONLY generated_partition ADD PRIMARY KEY (id)`, row: `3, 4`,
		on18: hasGenerated("generated_partition_1", setIndex("generated_partition_1", "id")),
	},
	{
		name: "generated_key", sql: `CREATE TABLE generated_key (id int, code text, g text GENERATED ALWAYS AS (lower(code)) STORED, PRIMARY KEY (id, g))`, row: `3, 'C'`,
		before18: generatedKey, on18: generatedKey,
	},
	{
		name: "generated_alone", sql: `CREATE TABLE generated_alone (code text, g text GENERATED ALWAYS AS (lower(code)) STORED PRIMARY KEY); ALTER TABLE generated_alone REPLICA IDENTITY FULL`, row: `'C'`,
		before18: generatedKey, on18: generatedKey,
	},
}

var identityIndex = regexp.MustCompile(`changeport_identity_\d+`)

// replicaIdentities checks why tables cannot be synced against what Postgres
// does: a table can be synced exactly if a delete from it, once published,
// succeeds and arrives with the row's whole primary key. Running the SQL a
// reason gives makes the table fit.
func replicaIdentities(t *testing.T, port int, certs pki) {
	conn, err := adminConnect(t.Context(), port, certs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	run := func(sql string) error {
		_, err := conn.PgConn().Exec(t.Context(), sql).ReadAll()
		return err
	}
	must := func(sql string) {
		t.Helper()
		if err := run(sql); err != nil {
			t.Fatalf("running %s: %v", sql, err)
		}
	}
	var version int
	if err := conn.QueryRow(t.Context(), `SELECT current_setting('server_version_num')::int / 10000`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	must(`CREATE SCHEMA identity; SET search_path = identity`)
	want := map[string]string{}
	for _, c := range identityCases {
		if c.only18 && version < 18 {
			continue
		}
		must(c.sql)
		want[c.name] = c.before18
		if version >= 18 {
			want[c.name] = c.on18
		}
		want[c.name] = strings.Replace(want[c.name], "Run +1", "Another partition needs a new one too. Run ", 1)
	}
	must(`SELECT pg_create_logical_replication_slot('identity', 'pgoutput')`)

	reasons := func() map[string]string {
		t.Helper()
		tables, err := listTables(t.Context(), conn, nil)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]string{}
		for _, info := range tables {
			if info.Schema != "identity" {
				continue
			}
			for _, c := range identityCases {
				if strings.Trim(c.name, `"`) == info.Name {
					got[c.name] = info.Reason
				}
			}
		}
		if len(got) != len(want) {
			t.Fatalf("listed %d tables, want %d", len(got), len(want))
		}
		return got
	}
	compare := func(when string, reasons map[string]string) {
		t.Helper()
		for _, c := range identityCases {
			reason, ok := reasons[c.name]
			if !ok {
				continue
			}
			must(`CREATE PUBLICATION identity FOR TABLE ` + c.name + ` ` + publish)
			must(`INSERT INTO ` + c.name + ` SELECT ` + c.row + ` WHERE NOT EXISTS (SELECT FROM ` + c.name + `)`)
			problem := run(`DELETE FROM ` + c.name)
			if problem == nil {
				problem = deletedKey(t, conn, c.name)
			}
			must(`DROP PUBLICATION identity`)
			if (problem == nil) != (reason == "") {
				t.Errorf("%s, publishing a delete from %s gives %v, but the reason not to sync it is %q", when, c.name, problem, reason)
			}
		}
	}

	got := reasons()
	for name, reason := range want {
		if stable := identityIndex.ReplaceAllString(got[name], "changeport_identity_N"); stable != reason {
			t.Errorf("%s cannot be synced because\n%q, want\n%q", name, stable, reason)
		}
	}
	compare("at first", got)

	// Of a table's partitions, a reason names one at a time.
	for range 2 {
		for _, reason := range reasons() {
			_, fix, _ := strings.Cut(reason, " Run ")
			for statement := range strings.SplitSeq(strings.TrimSuffix(fix, ";"), ";") {
				if statement != "" {
					must(statement)
				}
			}
		}
	}
	fixed := reasons()
	for name, reason := range fixed {
		if reason != "" && reason != generatedKey {
			t.Errorf("after running the SQL its reasons gave, %s cannot be synced: %s", name, reason)
		}
	}
	compare("after the SQL the reasons gave", fixed)
	must(`SELECT pg_drop_replication_slot('identity'); SET client_min_messages = warning; DROP SCHEMA identity CASCADE`)
}

// deletedKey reads the changes pgoutput publishes, the plugin sources use,
// and reports whether the last delete has a value for each column of the
// table's primary key.
func deletedKey(t *testing.T, conn *pgx.Conn, table string) error {
	t.Helper()
	rows, err := conn.Query(t.Context(), `SELECT data FROM pg_logical_slot_get_binary_changes('identity', NULL, NULL, 'proto_version', '1', 'publication_names', 'identity')`)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		t.Fatal(err)
	}
	var columns, given []string
	deleted := false
	for _, message := range messages {
		switch message[0] {
		case 'R':
			columns = relationColumns(message)
		case 'D':
			deleted, given = true, givenColumns(message, columns)
		}
	}
	if !deleted {
		return fmt.Errorf("no delete among %d messages", len(messages))
	}
	rows, err = conn.Query(t.Context(), `SELECT a.attname::text FROM pg_index i
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY ((i.indkey::int2[])[0:i.indnkeyatts - 1])
WHERE i.indrelid = $1::text::regclass AND i.indisprimary`, table)
	if err != nil {
		t.Fatal(err)
	}
	key, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	for _, column := range key {
		if !slices.Contains(given, column) {
			return fmt.Errorf("a delete with %q, without the key's %s", given, column)
		}
	}
	return nil
}

// relationColumns are the columns of a Relation message: the relation's OID,
// its schema and name, its replica identity, and by column its flags, name,
// type and type modifier.
func relationColumns(message []byte) []string {
	rest := message[5:]
	for range 2 {
		_, rest, _ = bytes.Cut(rest, []byte{0})
	}
	columns := make([]string, binary.BigEndian.Uint16(rest[1:]))
	rest = rest[3:]
	for i := range columns {
		name, after, _ := bytes.Cut(rest[1:], []byte{0})
		columns[i], rest = string(name), after[8:]
	}
	return columns
}

// givenColumns are those of the columns a Delete message has a value of: the
// relation's OID, K or O, and the old row, where a text value has a length.
func givenColumns(message []byte, columns []string) []string {
	var given []string
	rest := message[8:]
	for _, column := range columns {
		if rest[0] != 't' {
			rest = rest[1:]
			continue
		}
		given = append(given, column)
		rest = rest[5+binary.BigEndian.Uint32(rest[1:]):]
	}
	return given
}
