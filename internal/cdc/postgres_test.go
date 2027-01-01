package cdc

import (
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ReneP92/changeport/internal/postgrestest"
)

func adminConnection(port int, certs postgrestest.PKI) Connection {
	return Connection{Host: "localhost", Port: port, Database: postgrestest.Database, User: postgrestest.User, Password: postgrestest.Password, TLSMode: VerifyFull, CA: certs.CA}
}

// local checks databases on this machine.
var local = Checker{Guard: Guard{AllowPrivate: true}}

// statuses is the report's statuses by check, for comparing.
func statuses(report Report) map[CheckID]Status {
	result := map[CheckID]Status{}
	for _, r := range report.Results {
		result[r.Check] = r.Status
	}
	return result
}

// expect fails the test unless the report has the given statuses, and every
// check not given passed.
func expect(t *testing.T, step string, report Report, want map[CheckID]Status) {
	t.Helper()
	for _, result := range report.Results {
		status, ok := want[result.Check]
		if !ok {
			status = Pass
		}
		if result.Status != status {
			t.Errorf("%s: %s is %s, want %s: %s", step, result.Check, result.Status, status, result.Message)
		}
	}
	for check := range want {
		if _, ran := report.Result(check); !ran {
			t.Errorf("%s: no result for %s in %v", step, check, statuses(report))
		}
	}
}

func message(t *testing.T, report Report, check CheckID) string {
	t.Helper()
	result, ok := report.Result(check)
	if !ok {
		t.Fatalf("no result for %s", check)
	}
	return result.Message
}

const seed = `
CREATE SCHEMA "Sales";
CREATE TABLE public.orders (id bigint PRIMARY KEY, amount numeric(10, 2));
CREATE TABLE "Sales"."Order Lines" (id bigint PRIMARY KEY, sku text);
CREATE TABLE public.notes (body text);
CREATE TABLE public.codes (code text NOT NULL, label text);
CREATE UNIQUE INDEX codes_code ON public.codes (code);
ALTER TABLE public.codes REPLICA IDENTITY USING INDEX codes_code;
CREATE TABLE public.invoices (id uuid PRIMARY KEY, total numeric(10, 2));
CREATE TABLE public.readings (taken_at timestamptz PRIMARY KEY, value double precision);
CREATE TABLE public.events (id bigint, happened_at date, PRIMARY KEY (id, happened_at)) PARTITION BY RANGE (happened_at);
CREATE TABLE public.events_2026 PARTITION OF public.events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE public.events_2027 PARTITION OF public.events FOR VALUES FROM ('2027-01-01') TO ('2028-01-01');
INSERT INTO public.orders SELECT g, g FROM generate_series(1, 1000) g;
INSERT INTO public.events SELECT g, date '2026-06-01' + (g % 400) FROM generate_series(1, 2000) g;
ANALYZE;
`

func TestAgainstPostgres(t *testing.T) {
	postgrestest.Require(t)
	certs := postgrestest.NewPKI(t)
	for _, run := range []struct {
		image    string
		settings []string
		keepSize Status
	}{
		{postgrestest.OldestSupported, []string{"wal_level=logical"}, Warn},
		{postgrestest.Newest, []string{"wal_level=logical", "max_slot_wal_keep_size=1GB"}, Pass},
	} {
		t.Run(run.image, func(t *testing.T) {
			t.Parallel()
			port := postgrestest.Start(t, run.image, certs, run.settings...)
			postgrestest.Run(t, port, certs, seed)
			sourceLifecycle(t, port, certs, run.keepSize)
			replicaIdentities(t, port, certs)
			rowSecurity(t, port, certs, run.keepSize)
			countable(t, port, certs)
			certificates(t, port, certs)
		})
	}
	t.Run(postgrestest.TooOld, func(t *testing.T) {
		t.Parallel()
		port := postgrestest.Start(t, postgrestest.TooOld, certs, "wal_level=logical")
		report := local.Check(t.Context(), Target{Provider: Generic, Connection: adminConnection(port, certs), Names: testNames(t)})
		expect(t, "PostgreSQL 13", report, map[CheckID]Status{
			Version: Fail, WALLevel: Skipped, ReplicationRole: Skipped, Slots: Skipped, WALSenders: Skipped,
			WALKeepSize: Skipped, ReplicationConnection: Skipped,
		})
		if got := message(t, report, Version); !strings.HasPrefix(got, "The server runs PostgreSQL 13.23; Changeport needs 14 or newer.") {
			t.Errorf("version message = %q", got)
		}
	})
	t.Run("wal_level=replica", func(t *testing.T) {
		t.Parallel()
		port := postgrestest.Start(t, postgrestest.Newest, certs, "max_slot_wal_keep_size=1GB")
		report := local.Check(t.Context(), Target{Provider: RDS, Connection: adminConnection(port, certs), Names: testNames(t)})
		expect(t, "wal_level=replica", report, map[CheckID]Status{WALLevel: Fail, ReplicationRole: Warn, ReplicationConnection: Skipped})
		if got := message(t, report, WALLevel); !strings.Contains(got, "wal_level is replica). Set rds.logical_replication = 1") {
			t.Errorf("wal_level message = %q, want RDS's remedy", got)
		}
	})
}

// sourceLifecycle takes a source through its life on a database, running the
// SQL the console generates as the customer would, and checking after each
// step.
func sourceLifecycle(t *testing.T, port int, certs postgrestest.PKI, keepSize Status) {
	names, err := NamesFor("app", NewID())
	if err != nil {
		t.Fatal(err)
	}
	password := GeneratePassword()
	connection := Connection{Host: "localhost", Port: port, Database: "app", User: names.Role, Password: password, TLSMode: VerifyFull, CA: certs.CA}
	target := Target{Provider: Generic, Connection: connection, Names: names}

	// Before the first step, the role does not exist.
	expect(t, "before the role", local.Check(t.Context(), target), map[CheckID]Status{
		Authentication: Fail, Version: Skipped, WALLevel: Skipped, ReplicationRole: Skipped, Slots: Skipped,
		WALSenders: Skipped, WALKeepSize: Skipped, ReplicationConnection: Skipped,
	})

	role, err := RoleSQL(Generic, names, password)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, role.SQL)
	report := local.Check(t.Context(), target)
	expect(t, "after the role", report, map[CheckID]Status{WALKeepSize: keepSize})
	if got := message(t, report, ReplicationConnection); !strings.HasPrefix(got, "A replication connection identified system ") {
		t.Errorf("replication connection message = %q", got)
	}

	// The table picker lists the tables, without the partitions.
	tables, err := local.ListTables(t.Context(), connection)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[Table]TableInfo{}
	for _, info := range tables {
		listed[info.Table] = info
	}
	orders, lines, notes, codes, events := Table{"public", "orders"}, Table{"Sales", "Order Lines"}, Table{"public", "notes"}, Table{"public", "codes"}, Table{"public", "events"}
	invoices, readings := Table{"public", "invoices"}, Table{"public", "readings"}
	// A unique replica identity alone, or a key Debezium cannot copy by,
	// leaves a table out.
	if len(tables) != 7 || !listed[orders].Keyed || !listed[lines].Keyed || !listed[invoices].Keyed || listed[codes].Keyed || listed[readings].Keyed || listed[notes].Keyed ||
		!listed[events].Keyed || !listed[events].Partitioned || listed[orders].Readable {
		t.Errorf("ListTables() = %+v, want 7 tables, all but notes, codes and readings keyed, events partitioned, none readable yet", tables)
	}
	if !strings.HasPrefix(listed[readings].Reason, "Its primary key has a column of type timestamptz,") || !strings.HasPrefix(listed[codes].Reason, "It has no primary key") {
		t.Errorf("reasons of readings and codes = %q and %q", listed[readings].Reason, listed[codes].Reason)
	}
	if listed[orders].EstimatedRows != 1000 || listed[events].EstimatedRows != 2000 {
		t.Errorf("estimated rows of orders and events = %d and %d, want 1000 and 2000", listed[orders].EstimatedRows, listed[events].EstimatedRows)
	}
	if !strings.HasPrefix(listed[notes].Reason, "It has no primary key,") {
		t.Errorf("notes's reason = %q", listed[notes].Reason)
	}

	// Choosing tables before the second step.
	target.Tables = []Table{orders, lines, events}
	expect(t, "before the tables' SQL", local.Check(t.Context(), target), map[CheckID]Status{
		WALKeepSize: keepSize, ReadAccess: Fail, Publication: Fail, Published: Skipped,
	})
	withMissing := target
	withMissing.Tables = []Table{orders, {"public", "events_2026"}, notes}
	report = local.Check(t.Context(), withMissing)
	expect(t, "a partition and a table without a key", report, map[CheckID]Status{
		WALKeepSize: keepSize, Tables: Fail, Keys: Skipped, ReadAccess: Skipped, Publication: Skipped, Published: Skipped,
	})
	if got := message(t, report, Tables); !strings.HasPrefix(got, "Not found: public.events_2026.") {
		t.Errorf("tables message = %q", got)
	}
	withMissing.Tables = []Table{orders, notes}
	expect(t, "a table without a key", local.Check(t.Context(), withMissing), map[CheckID]Status{
		WALKeepSize: keepSize, Keys: Fail, ReadAccess: Fail, Publication: Fail, Published: Skipped,
	})

	tablesSQL, err := TablesSQL(names, target.Tables, nil)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, tablesSQL.SQL)
	expect(t, "after the tables' SQL", local.Check(t.Context(), target), map[CheckID]Status{WALKeepSize: keepSize})

	// A publication of a source made before truncates were published.
	postgrestest.Run(t, port, certs, "ALTER PUBLICATION "+names.Publication+" SET (publish = 'insert, update, delete')")
	report = local.Check(t.Context(), target)
	want := "The publication " + names.Publication + " does not publish truncates. Run ALTER PUBLICATION \"" + names.Publication +
		"\" SET (publish = 'insert, update, delete, truncate')."
	if got := message(t, report, Publication); got != want {
		t.Errorf("publication message = %q, want %q", got, want)
	}
	postgrestest.Run(t, port, certs, "ALTER PUBLICATION "+names.Publication+" SET (publish = 'insert')")
	if got := message(t, local.Check(t.Context(), target), Publication); !strings.Contains(got, "does not publish deletes, truncates and updates.") {
		t.Errorf("publication message = %q", got)
	}
	postgrestest.Run(t, port, certs, "ALTER PUBLICATION "+names.Publication+" SET (publish = 'insert, update, delete, truncate')")
	expect(t, "after publishing truncates", local.Check(t.Context(), target), map[CheckID]Status{WALKeepSize: keepSize})

	// Adding and removing tables.
	add, err := AddTablesSQL(names, []Table{invoices}, nil)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, add.SQL)
	target.Tables = append(target.Tables, invoices)
	expect(t, "after adding a table", local.Check(t.Context(), target), map[CheckID]Status{WALKeepSize: keepSize})
	remove, err := RemoveTablesSQL(names, []Table{lines}, []Table{orders, events, invoices})
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, remove.SQL)
	report = local.Check(t.Context(), target)
	expect(t, "checking a removed table", report, map[CheckID]Status{WALKeepSize: keepSize, ReadAccess: Fail, Published: Fail})
	target.Tables = []Table{orders, events, invoices}
	expect(t, "after removing a table", local.Check(t.Context(), target), map[CheckID]Status{WALKeepSize: keepSize})

	// The connector creates the slot, which the checks then find, and
	// DropSlotSQL drops.
	createSlot(t, connection, names.Slot)
	report = local.Check(t.Context(), target)
	if got := message(t, report, Slots); got != "The source's replication slot "+names.Slot+" exists." {
		t.Errorf("slots message = %q", got)
	}
	postgrestest.Run(t, port, certs, DropSlotSQL(names).SQL)
	if got := message(t, local.Check(t.Context(), target), Slots); strings.Contains(got, "exists") {
		t.Errorf("after DropSlotSQL, slots message = %q", got)
	}

	// The source controller reads the slot and drops it as the role.
	if state, err := local.Slot(t.Context(), target.Connection, names.Slot); err != nil || state.Exists {
		t.Errorf("Slot() of a dropped slot = %+v, %v", state, err)
	}
	createSlot(t, target.Connection, names.Slot)
	postgrestest.Run(t, port, certs, "CREATE TABLE wal_filler AS SELECT g, repeat('x', 100) AS x FROM generate_series(1, 10000) g")
	state, err := local.Slot(t.Context(), target.Connection, names.Slot)
	if err != nil || !state.Exists || state.Active || state.RetainedBytes < 1_000_000 || state.WALStatus != "reserved" {
		t.Errorf("Slot() = %+v, %v; want an inactive slot keeping the filler's WAL, reserved", state, err)
	}
	if state.Confirmed == 0 || state.WALEnd-state.Confirmed < 1_000_000 {
		t.Errorf("the slot confirmed %d of the WAL's %d bytes, want where it was made, before the filler", state.Confirmed, state.WALEnd)
	}
	if (state.SafeWALSize != nil) != (keepSize == Pass) {
		t.Errorf("safe WAL size = %v with max_slot_wal_keep_size %s", state.SafeWALSize, keepSize)
	}
	if existed, err := local.DropSlot(t.Context(), target.Connection, names.Slot); !existed || err != nil {
		t.Errorf("DropSlot() = %t, %v", existed, err)
	}
	if existed, err := local.DropSlot(t.Context(), target.Connection, names.Slot); existed || err != nil {
		t.Errorf("DropSlot() of a dropped slot = %t, %v", existed, err)
	}

	// A new password replaces the old one.
	newPassword := GeneratePassword()
	rotate, err := PasswordSQL(Generic, names, newPassword)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, rotate.SQL)
	if result, _ := local.Check(t.Context(), target).Result(Authentication); result.Status != Fail {
		t.Errorf("the old password still logs in: %+v", result)
	}
	target.Connection.Password = newPassword
	expect(t, "after a new password", local.Check(t.Context(), target), map[CheckID]Status{WALKeepSize: keepSize})

	// A role that may not replicate.
	plain := target
	plain.Connection.User, plain.Connection.Password = "plain", "plain-password"
	postgrestest.Run(t, port, certs, `CREATE ROLE plain LOGIN PASSWORD 'plain-password'`)
	report = local.Check(t.Context(), plain)
	if result, _ := report.Result(ReplicationRole); result.Status != Fail || !strings.Contains(result.Message, "Run ALTER ROLE plain WITH REPLICATION as a superuser.") {
		t.Errorf("a plain role: %+v", result)
	}

	// The superuser passes with a warning.
	superuser := target
	superuser.Connection = adminConnection(port, certs)
	if result, _ := local.Check(t.Context(), superuser).Result(ReplicationRole); result.Status != Warn {
		t.Errorf("the superuser: %+v", result)
	}

	// Cleaning up removes the role, the publication and the slot.
	createSlot(t, target.Connection, names.Slot)
	cleanup, err := CleanupSQL(Generic, names, target.Tables)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, cleanup.SQL)
	if result, _ := local.Check(t.Context(), target).Result(Authentication); result.Status != Fail {
		t.Errorf("the role logs in after the cleanup: %+v", result)
	}
}

// rowSecurity checks tables whose row-level security hides rows from the
// source's role, which reads the rest without an error: a copy would miss
// them.
func rowSecurity(t *testing.T, port int, certs postgrestest.PKI, keepSize Status) {
	names, err := NamesFor("secured", NewID())
	if err != nil {
		t.Fatal(err)
	}
	password := GeneratePassword()
	connection := Connection{Host: "localhost", Port: port, Database: "app", User: names.Role, Password: password, TLSMode: VerifyFull, CA: certs.CA}
	open, hidden, partial, parted := Table{"secured", "open"}, Table{"secured", "hidden"}, Table{"secured", "Partly Hidden"}, Table{"secured", "parted"}
	target := Target{Provider: Generic, Connection: connection, Names: names, Tables: []Table{open, hidden, partial, parted}}
	secured := []Table{hidden, partial, parted}
	postgrestest.Run(t, port, certs, `
CREATE SCHEMA secured;
CREATE TABLE secured.open (id bigint PRIMARY KEY);
CREATE TABLE secured.hidden (id bigint PRIMARY KEY);
CREATE TABLE secured."Partly Hidden" (id bigint PRIMARY KEY);
CREATE TABLE secured.parted (id bigint PRIMARY KEY) PARTITION BY RANGE (id);
CREATE TABLE secured.parted_1 PARTITION OF secured.parted FOR VALUES FROM (1) TO (1000);
INSERT INTO secured.open SELECT generate_series(1, 100);
INSERT INTO secured.hidden SELECT generate_series(1, 100);
INSERT INTO secured."Partly Hidden" SELECT generate_series(1, 100);
INSERT INTO secured.parted SELECT generate_series(1, 100);
ALTER TABLE secured.hidden ENABLE ROW LEVEL SECURITY;
ALTER TABLE secured."Partly Hidden" ENABLE ROW LEVEL SECURITY;
CREATE POLICY few ON secured."Partly Hidden" FOR SELECT USING (id <= 30);
CREATE POLICY writers ON secured.hidden FOR INSERT WITH CHECK (true);
CREATE POLICY updaters ON secured.hidden FOR UPDATE USING (true);
ALTER TABLE secured.parted ENABLE ROW LEVEL SECURITY;`)
	role, err := RoleSQL(Generic, names, password)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, role.SQL)

	check := func(step string, status Status, text string) {
		t.Helper()
		report := local.Check(t.Context(), target)
		want := map[CheckID]Status{WALKeepSize: keepSize}
		if status != Pass {
			want[ReadAccess] = status
		}
		expect(t, step, report, want)
		if got := message(t, report, ReadAccess); got != text {
			t.Errorf("%s: read access message =\n%s\nwant\n%s", step, got, text)
		}
	}
	listed := func(step string, want ...Table) {
		t.Helper()
		tables, err := local.ListTables(t.Context(), connection)
		if err != nil {
			t.Fatal(err)
		}
		var got []Table
		for _, info := range tables {
			if info.RowSecurity {
				got = append(got, info.Table)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: the tables with row security are %v, want %v", step, got, want)
		}
	}
	// rows are how many of a table's 100 rows the role reads.
	rows := func(table Table) (n int) {
		t.Helper()
		var trace connectTrace
		config, err := local.config(connection, false, &trace)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := pgx.ConnectConfig(t.Context(), config)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close(t.Context()) }()
		if err := conn.QueryRow(t.Context(), "SELECT count(*) FROM "+identifier(table.Schema)+"."+identifier(table.Name)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	everyRow := names.Role + " may read every table."

	listed("before the tables' SQL", partial, hidden, parted)
	unaware, err := TablesSQL(names, target.Tables, nil)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, unaware.SQL)
	policyOf := func(table string) string {
		return `CREATE POLICY "` + names.Role + `" ON "secured"."` + table + `" FOR SELECT TO "` + names.Role + `" USING (true);`
	}
	check("without policies", Fail, "Row-level security hides rows of secured.hidden, secured.Partly Hidden, secured.parted from "+names.Role+
		", so copying them would miss those rows. Run "+policyOf("hidden")+" as the owner of the table, and the same for secured.Partly Hidden, secured.parted.")

	// The tables' SQL with the tables' row security known, on a source that
	// starts over.
	postgrestest.Run(t, port, certs, "DROP PUBLICATION "+identifier(names.Publication))
	aware, err := TablesSQL(names, target.Tables, secured)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, aware.SQL)
	check("with the policies", Pass, everyRow)
	listed("with the policies")
	for _, table := range target.Tables {
		if n := rows(table); n != 100 {
			t.Errorf("the role reads %d rows of %s, want 100", n, table)
		}
	}

	// A restrictive policy hides rows whatever other policies allow.
	postgrestest.Run(t, port, certs, `CREATE POLICY tenants ON secured.hidden AS RESTRICTIVE USING (id > 50)`)
	if n := rows(hidden); n != 50 {
		t.Errorf("the role reads %d rows through a restrictive policy, want 50", n)
	}
	check("a restrictive policy", Fail, "The restrictive policy tenants hides rows of secured.hidden from "+names.Role+
		", so copying it would miss those rows. Run ALTER ROLE \""+names.Role+"\" BYPASSRLS; as a role that may, or limit the policy to other roles.")
	postgrestest.Run(t, port, certs, `ALTER ROLE `+identifier(names.Role)+` BYPASSRLS`)
	check("a role that bypasses row security", Pass, everyRow)
	postgrestest.Run(t, port, certs, `ALTER ROLE `+identifier(names.Role)+` NOBYPASSRLS; DROP POLICY tenants ON secured.hidden;
CREATE POLICY others ON secured.hidden AS RESTRICTIVE TO postgres USING (false)`)
	check("a restrictive policy of another role", Pass, everyRow)

	// Row security turned on after the source started.
	postgrestest.Run(t, port, certs, `ALTER TABLE secured.open ENABLE ROW LEVEL SECURITY`)
	check("row security turned on later", Fail, "Row-level security hides rows of secured.open from "+names.Role+
		", so copying it would miss those rows. Run "+policyOf("open")+" as the owner of the table.")
	postgrestest.Run(t, port, certs, `CREATE POLICY everyone ON secured.open FOR SELECT USING (true)`)
	check("a policy of the customer's own that shows every row", Pass, everyRow)

	// A policy of a role that the source's role belongs to counts only if it
	// inherits that role's rights.
	postgrestest.Run(t, port, certs, `DROP POLICY everyone ON secured.open; CREATE ROLE readers; GRANT readers TO `+identifier(names.Role)+`;
CREATE POLICY readers ON secured.open FOR SELECT TO readers USING (true)`)
	check("a policy of an inherited role", Pass, everyRow)
	if n := rows(open); n != 100 {
		t.Errorf("the role reads %d rows through an inherited role's policy, want 100", n)
	}
	// From PostgreSQL 16 on a membership says whether it inherits, before
	// only the role does.
	notInherited := map[bool]string{true: "GRANT readers TO " + identifier(names.Role) + " WITH INHERIT FALSE", false: "ALTER ROLE " + identifier(names.Role) + " NOINHERIT"}
	postgrestest.Run(t, port, certs, notInherited[serverVersion(t, port, certs) >= 160000])
	if n := rows(open); n != 0 {
		t.Errorf("the role reads %d rows through the policy of a role it does not inherit, want none", n)
	}
	check("a policy of a role not inherited", Fail, "Row-level security hides rows of secured.open from "+names.Role+
		", so copying it would miss those rows. Run "+policyOf("open")+" as the owner of the table.")

	cleanup, err := CleanupSQL(Generic, names, target.Tables)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, cleanup.SQL)
	conn, err := postgrestest.Connect(t.Context(), port, certs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	var left int
	if err := conn.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM pg_roles WHERE rolname = $1) + (SELECT count(*) FROM pg_policies WHERE policyname = $1)`, names.Role).Scan(&left); err != nil || left != 0 {
		t.Errorf("the cleanup leaves %d roles and policies, %v", left, err)
	}
}

// countable checks what the sink needs to count a table: a session that
// writes nothing, and why a count would not see every row.
func countable(t *testing.T, port int, certs postgrestest.PKI) {
	names, err := NamesFor("counted", NewID())
	if err != nil {
		t.Fatal(err)
	}
	password := GeneratePassword()
	connection := Connection{Host: "localhost", Port: port, Database: "app", User: names.Role, Password: password, TLSMode: VerifyFull, CA: certs.CA}
	role, err := RoleSQL(Generic, names, password)
	if err != nil {
		t.Fatal(err)
	}
	table := Table{"counted", "Orders"}
	tables, err := TablesSQL(names, []Table{table}, nil)
	if err != nil {
		t.Fatal(err)
	}
	postgrestest.Run(t, port, certs, `CREATE SCHEMA counted; CREATE TABLE counted."Orders" (id bigint PRIMARY KEY); INSERT INTO counted."Orders" SELECT generate_series(1, 100)`)

	if _, err := local.Connect(t.Context(), connection); err == nil || !strings.HasPrefix(err.Error(), "The password of role "+names.Role+" is wrong") {
		t.Errorf("connecting without the role fails with %v", err)
	}
	postgrestest.Run(t, port, certs, role.SQL)
	conn, err := local.Connect(t.Context(), connection)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	var readOnly, timeout, dates string
	if err := conn.QueryRow(t.Context(), `SELECT current_setting('transaction_read_only'), current_setting('statement_timeout'), current_setting('datestyle')`).Scan(&readOnly, &timeout, &dates); err != nil ||
		readOnly != "on" || timeout != "10s" || !strings.HasPrefix(dates, "ISO") {
		t.Errorf("the session has transaction_read_only = %s, statement_timeout = %s, datestyle = %s, %v", readOnly, timeout, dates, err)
	}

	check := func(step, want string) {
		t.Helper()
		problem, err := local.CheckRows(t.Context(), conn, names, table)
		if err != nil || problem != want {
			t.Errorf("%s: the problem is\n%q, %v, want\n%q", step, problem, err, want)
		}
	}
	check("before the tables' SQL", names.Role+" may not read counted.Orders. Run the second step's SQL.")
	postgrestest.Run(t, port, certs, tables.SQL)
	check("an open table", "")
	postgrestest.Run(t, port, certs, `ALTER TABLE counted."Orders" ENABLE ROW LEVEL SECURITY`)
	policy := `CREATE POLICY "` + names.Role + `" ON "counted"."Orders" FOR SELECT TO "` + names.Role + `" USING (true);`
	check("row-level security", "Row-level security hides rows of counted.Orders from "+names.Role+", so counting it would miss those rows. Run "+policy+" as the owner of the table.")
	postgrestest.Run(t, port, certs, policy+` CREATE POLICY tenants ON counted."Orders" AS RESTRICTIVE USING (id > 50)`)
	check("a restrictive policy", "The restrictive policy tenants hides rows of counted.Orders from "+names.Role+
		", so counting it would miss those rows. Run ALTER ROLE \""+names.Role+"\" BYPASSRLS; as a role that may, or limit the policy to other roles.")
	postgrestest.Run(t, port, certs, `DROP POLICY tenants ON counted."Orders"`)
	check("with the policy", "")
	if serverVersion(t, port, certs) >= 150000 {
		postgrestest.Run(t, port, certs, `ALTER PUBLICATION `+identifier(names.Publication)+` SET TABLE counted."Orders" WHERE (id > 10)`)
		check("a row filter", "The publication "+names.Publication+" publishes only the rows of counted.Orders with (id > 10). Run ALTER PUBLICATION "+identifier(names.Publication)+
			` DROP TABLE "counted"."Orders"; ALTER PUBLICATION `+identifier(names.Publication)+` ADD TABLE "counted"."Orders"; then resync the table.`)
	}
	postgrestest.Run(t, port, certs, `DROP TABLE counted."Orders"; DROP SCHEMA counted`)
	check("a dropped table", "The table counted.Orders does not exist in Postgres.")
	_ = conn.Close(t.Context())
	postgrestest.Run(t, port, certs, `DROP PUBLICATION `+identifier(names.Publication)+`; DROP OWNED BY `+identifier(names.Role)+`; DROP ROLE `+identifier(names.Role))
}

func serverVersion(t *testing.T, port int, certs postgrestest.PKI) (version int) {
	t.Helper()
	conn, err := postgrestest.Connect(t.Context(), port, certs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	if err := conn.QueryRow(t.Context(), "SELECT current_setting('server_version_num')::int").Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

// createSlot creates a logical replication slot over a replication
// connection, as Debezium does.
func createSlot(t *testing.T, connection Connection, slot string) {
	t.Helper()
	var trace connectTrace
	config, err := local.config(connection, true, &trace)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgconn.ConnectConfig(t.Context(), &config.Config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	if _, err := conn.Exec(t.Context(), "CREATE_REPLICATION_SLOT "+identifier(slot)+" LOGICAL pgoutput").ReadAll(); err != nil {
		t.Fatalf("creating slot %s: %v", slot, err)
	}
}

// certificates checks the certificate checks against a real server.
func certificates(t *testing.T, port int, certs postgrestest.PKI) {
	byAddress := adminConnection(port, certs)
	byAddress.Host = "127.0.0.1"
	report := local.Check(t.Context(), Target{Provider: Generic, Connection: byAddress, Names: testNames(t)})
	if got := message(t, report, Certificate); got != "The server's certificate is not for 127.0.0.1: it names localhost. Connect to a name it has, or choose verify-ca with the database's CA." {
		t.Errorf("verify-full by address: %q", got)
	}

	byAddress.TLSMode = VerifyCA
	if result, _ := local.Check(t.Context(), Target{Provider: Generic, Connection: byAddress, Names: testNames(t)}).Result(Certificate); result.Status != Pass {
		t.Errorf("verify-ca by address: %+v", result)
	}

	otherCA := adminConnection(port, certs)
	otherCA.CA = postgrestest.NewPKI(t).CA
	if got := message(t, local.Check(t.Context(), Target{Provider: Generic, Connection: otherCA, Names: testNames(t)}), Certificate); !strings.HasPrefix(got, "The server's certificate is not signed by the given CA.") {
		t.Errorf("another CA: %q", got)
	}
	otherCA.TLSMode = VerifyCA
	if got := message(t, local.Check(t.Context(), Target{Provider: Generic, Connection: otherCA, Names: testNames(t)}), Certificate); !strings.HasPrefix(got, "The server's certificate is not signed by the given CA.") {
		t.Errorf("another CA with verify-ca: %q", got)
	}
	noCA := adminConnection(port, certs)
	noCA.CA = ""
	// macOS verifies against the system's authorities itself, and says only
	// that the certificate is not trusted; the console runs on Linux.
	got := message(t, local.Check(t.Context(), Target{Provider: Generic, Connection: noCA, Names: testNames(t)}), Certificate)
	if !strings.HasPrefix(got, "The server's certificate is not signed by a public certificate authority.") &&
		(runtime.GOOS != "darwin" || !strings.HasPrefix(got, "The server's certificate is not trusted")) {
		t.Errorf("no CA: %q", got)
	}

	wrongPassword := adminConnection(port, certs)
	wrongPassword.Password = "wrong"
	if got := message(t, local.Check(t.Context(), Target{Provider: Generic, Connection: wrongPassword, Names: testNames(t)}), Authentication); got != "The password of role postgres is wrong, or the role does not exist." {
		t.Errorf("a wrong password: %q", got)
	}
	noDatabase := adminConnection(port, certs)
	noDatabase.Database = "missing"
	if got := message(t, local.Check(t.Context(), Target{Provider: Generic, Connection: noDatabase, Names: testNames(t)}), Authentication); got != "The database missing does not exist." {
		t.Errorf("a missing database: %q", got)
	}

	// Without private addresses allowed, the guard refuses localhost.
	guarded := Checker{}
	if got := message(t, guarded.Check(t.Context(), Target{Provider: Generic, Connection: adminConnection(port, certs), Names: testNames(t)}), Reachable); !strings.HasPrefix(got, "The host localhost resolves to ") || !strings.Contains(got, "which is not public") {
		t.Errorf("guarded localhost: %q", got)
	}
}
