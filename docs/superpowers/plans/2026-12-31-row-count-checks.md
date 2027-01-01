# Row count checks Implementation Plan (CHA-142)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Each table of a Postgres source is counted in Postgres and in Snowflake about daily, compared exactly whatever is written meanwhile, and a confirmed difference reaches the customer and us at the same time.

**Architecture:** A new package, `internal/rowcount`, counts a Postgres table in short pieces and works out what the pieces missed. The sink runs the checks: it reads the topic for those changes, counts Snowflake right after a catch-up, and reports into the destination's status. The provisioner exports the metric from the status, so that alerts keep firing while the sink is down.

**Tech Stack:** Go, pgx, franz-go, gosnowflake, controller-runtime, VictoriaMetrics and vmalert, React with Bun, Playwright.

**Spec:** [2026-12-30-row-count-checks-design.md](../specs/2026-12-30-row-count-checks-design.md)

## Global Constraints

- A piece starts at 10,000 rows, then follows the last one's time towards 100 ms, between 1,000 and 100,000 rows. After each piece the run rests three times as long as the piece took. Each query has a time limit of 10 seconds. No transaction spans two pieces.
- One connection per source, and one table counted in Postgres at a time per customer.
- `start` is 10 minutes before the count. Counting Postgres takes at most 6 hours, or half the topic's retention if that is shorter.
- A table is checked daily, and again an hour after an attempt without a result. A destination without changes wakes its warehouse at most once a day for all of its tables.
- The copy `_CHANGEPORT_COUNTED_<KEY>` is made before a difference is said anywhere, and dropped 14 days after it was found.
- The console and docs say "row counts match", never "identical". "Not checked" always says why and never looks like a match.
- Logs, metrics and status hold counts and key ranges, no other values, and never a range of text keys.
- Custom sources' topics are not checked. The privileges of the setup SQL do not grow, in Postgres or in Snowflake. One sink per customer, from the one template, within 1 GiB.
- No em dashes (`just check-text`); no comments that narrate code; no hand edits of generated files (`just generate`, `just golden`). New metrics are described in `docs/metrics-labels.md`, in the task that adds them. Commits carry no agent attribution.
- The Snowflake test account has 50 credits a month: run its tests by name while working, and the whole suite once per task.

## Review Focus

1. A confirmed difference, and then a partition is dropped: the difference stays and its alert keeps firing, rather than turning into a known one (Task 6).
2. An admin resyncs while a check runs, or between its first and second count: the run ends without a result, and never compares the old rows with the new (Task 5).
3. The source's password was changed, or its database refuses connections: the table says "not checked" with the reason, its last result stays, and the sink goes on landing changes (Task 5).
4. The transaction counter passes 4 billion between two pieces: the changes on either side are still attributed right (Task 2).
5. A destination is deleted, or a table taken out of it, while a difference is shown: its metric and alert end, and its saved copy is not forgotten (Tasks 4 and 7).

## Files

| File | Responsibility |
| --- | --- |
| `internal/rowcount/snapshot.go` | Which transactions a snapshot saw |
| `internal/rowcount/ledger.go` | What the pieces missed; no I/O |
| `internal/rowcount/keys.go` | A change's key as Postgres reads it |
| `internal/rowcount/source.go` | The queries to the customer's Postgres |
| `internal/sink/counting.go` | The queries to Snowflake: counts, ranges, the saved copy |
| `internal/sink/checkrun.go` | One run for one table |
| `internal/sink/checkplan.go` | Which table is counted when; no I/O and no clock |
| `internal/sink/checks.go` | Ties the runs to the engine's catch-ups and the status |

---

### Task 1: Answer the design's four questions (throwaway)

**Files:**
- Create, never committed: `cmd/countspike/main.go`
- Modify: the design, with the results

**Interfaces:**
- Produces: how a run knows Kafka has a change (the slot's position, or a marker of ours), and how it reads the topic; Tasks 2, 3 and 5 follow what the design says after this task

- [ ] **Step 1: Transaction IDs.** On the local platform, with Postgres 14.24 and 18.6 as sources, write in plain transactions, with savepoints and with a rolled back savepoint. Compare each message's `source.txId` with `pg_current_xact_id()` noted in the same transaction. Expected: equal in its lower 32 bits. Repeat on a server whose counter was moved past 4 billion with `pg_resetwal -e 1` before its first start.
- [ ] **Step 2: The slot's position.** Under 200 changes a second, 1,000 times: commit a row, note `pg_current_wal_insert_lsn()`, wait until the slot's `confirmed_flush_lsn` is past it, then read the topic's end. Expected: the row is always before that end. Repeat while Kafka Connect is killed ten times.
- [ ] **Step 3: A quiet database.** Without writes, measure how long the slot takes to pass a noted position. If it takes over a minute, or Step 2 ever fails, the run waits for a marker instead: `pg_logical_emit_message(true, 'changeport.count', '')`, and the design says so.
- [ ] **Step 4: Reading the topic.** Read a million changes of 1 KB with the sink's decoder, and then only the key, `op` and `source.txId`. Record changes a second and memory.
- [ ] **Step 5: Partitions.** Count 20 million rows over 1,000 partitions in pieces, once with the partition key leading the primary key and once with it last. Expected: pieces within twice the time of an ordinary table's.
- [ ] **Step 6: One statement in Snowflake.** While a MERGE of 1,000 rows with its offsets commits every second, run the count of Task 4 200 times. Expected: the count and the position always belong together. As the destination's role, check that `CREATE TRANSIENT TABLE ... CLONE` works on a table the role made and on one it took over.
- [ ] **Step 7: Write the results into the design and delete the program. Gate:** stop and bring them to the user when an answer needs more than the remedy the design names.

### Task 2: What the pieces missed

**Files:**
- Create: `internal/rowcount/{snapshot,ledger}.go`
- Test: `internal/rowcount/{snapshot,ledger}_test.go`

**Interfaces:**
- Produces:
  - `type Snapshot struct{ Xmin, Xmax uint64; Running []uint64 }`, `ParseSnapshot(text string) (Snapshot, error)`, `(Snapshot) Sees(xid uint64) bool`, `(Snapshot) Widen(xid uint32) uint64`
  - `type Key []string`, a key's columns as Postgres reads them
  - `type Piece struct{ Rows int64; Last Key; Snapshot Snapshot }`; the last piece has no `Last`
  - `type Count struct{ Pieces []Piece; StartedAt, EndedAt time.Time; Partitions string }`, `(Count) Rows() int64`
  - `type Change struct{ XID uint32; Delta int64; Key Key }`; `Delta` is 1 or -1
  - `type Comparison struct{ Key, Bound Key }`, `type Comparer interface{ AtOrBelow(ctx context.Context, comparisons []Comparison) ([]bool, error) }`
  - `NewLedger(count Count, comparer Comparer) *Ledger`, `(*Ledger) Add(ctx context.Context, changes []Change) error`, `(*Ledger) Missed() int64`

A transaction's first piece is the first whose snapshot sees it, found by binary search, as later pieces see all that earlier ones saw. Its change is missed exactly if its key is at or below the end of the piece before that one. A transaction no piece saw is always missed, and one the first piece saw never is, without a comparison for either.

- [ ] **Step 1: Write the failing tests for the snapshot:** `100:105:101,103` sees 99, 100, 102 and 104, and neither 101, 103, 105 nor 106; `100:100:` sees 99 and not 100. `Widen` takes the 64-bit number nearest to the snapshot's `Xmax`: with `Xmax` 1<<32+10, 5 becomes 1<<32+5 and 4294967290 stays; with `Xmax` 1<<32-10, 5 becomes 1<<32+5.
- [ ] **Step 2: Write the failing tests for the ledger,** with three pieces ending at 10, 20 and nothing, whose snapshots see up to 100, 200 and 300, and a comparer over integers that records its calls:

| Change | Missed |
| --- | --- |
| +1 by 50, any key | 0, without a call |
| +1 by 150 (first seen by the second piece), key 10 | +1 |
| The same, key 11 | 0 |
| -1 by 250 (first seen by the third), key 20 | -1 |
| The same, key 21 | 0 |
| +1 by 350 (seen by none), any key | +1, without a call |

- [ ] **Step 3: Write the failing test `TestTheLedgerIsExact`:** a simulated table under random inserts, deletes and changed keys in overlapping transactions, counted in random pieces, 2,000 seeds. Expected: the pieces' sum plus `Missed()` is the table's true count at the end, each time.
- [ ] **Step 4: Run them.** `go test ./internal/rowcount/` fails, as nothing is defined.
- [ ] **Step 5: Implement.** `Add` sends the comparer at most 1,000 comparisons at a time.
- [ ] **Step 6: Run them with `-race`.** Expected: PASS. Turn "at or below" into "below" once, and see Steps 2 and 3 fail.
- [ ] **Step 7: Commit** "Work out which changes a count in pieces missed".

### Task 3: Counting in Postgres

**Files:**
- Create: `internal/rowcount/{source,keys}.go`, `internal/postgrestest/postgrestest.go` (the servers in Docker, moved out of `internal/cdc/postgres_test.go`)
- Modify: `internal/cdc/{checks,slot}.go`, `internal/cdc/{postgres,identity}_test.go`
- Test: `internal/rowcount/{source,keys}_test.go`

**Interfaces:**
- Consumes: `Piece`, `Count`, `Comparison` from Task 2
- Produces:
  - `(cdc.Checker) Connect(ctx context.Context, connection cdc.Connection) (*pgx.Conn, error)`: guarded, over TLS, with `default_transaction_read_only` on and `statement_timeout` 10 s
  - `(cdc.Checker) CheckRows(ctx context.Context, conn *pgx.Conn, names cdc.Names, table cdc.Table) (problem string, err error)`: why the role does not read every row, or a row filter of the publication, in the words of `read_access`; empty if it reads all
  - `type Source struct{ Conn *pgx.Conn; Sleep func(context.Context, time.Duration) error }`
  - `(Source) Describe(ctx context.Context, table cdc.Table) (TableShape, error)`, `type TableShape struct{ Key []KeyColumn; EstimatedRows int64; Partitions string }`, `type KeyColumn struct{ Name, Type, Collation string }`; `Partitions` is the SHA-256 of the leaf partitions' oid and storage, empty for an ordinary table
  - `(Source) Count(ctx context.Context, table cdc.Table, shape TableShape, progress func(rows int64)) (Count, error)`
  - `(Source) Comparer(shape TableShape) Comparer`
  - `KeyOf(shape TableShape, row map[string]any) (Key, error)`: the key of a decoded change's row, by the columns' names
  - `type NotCountable struct{ Reason string }`, an error whose reason the console shows

The walk for a key of several columns compares rows, `(a, b) > ($1, $2)`, so that the index serves it. Postgres compares the changes' keys as the column's type and collation, by name. A piece that takes over 10 seconds is tried again at a tenth of its size, down to 1,000 rows.

- [ ] **Step 1: Move the test servers** into `internal/postgrestest`, and run `go test ./internal/cdc/` with `CHANGEPORT_POSTGRES_TESTS=1`. Expected: PASS as before.
- [ ] **Step 2: Write the failing test `TestKeysReadAsPostgresWritesThem`:** for every key type `tablesQuery` accepts, five values including the type's extremes, taken from real messages of Task 1 kept as `testdata/keys.json`. `KeyOf` gives a text that Postgres reads back as the same value.
- [ ] **Step 3: Write the failing test `TestCountIsExactUnderWrites`,** on 14.24 and 18.6, 20 seconds each: 8 connections insert, delete and change keys with savepoints, while a table of 100,000 rows is counted. The changes come from a slot read with pgoutput, as `identity_test.go` does. Expected: rows plus missed equal `count(*)` at the end, for the keys `bigint`, `uuid`, `text COLLATE "de-x-icu"`, `(int, text)`, and a table with 20 partitions.
- [ ] **Step 4: Write the failing tests for the limits,** with a fake `Sleep`: every rest is three times its piece; pieces stay between 1,000 and 100,000 rows; no transaction of the role is open between two pieces (`pg_stat_activity`). With a trigger that slows each row down, 1,000 rows over 10 seconds end as `NotCountable{"Postgres took longer than 10 seconds to count 1,000 of the table's rows."}`.
- [ ] **Step 5: Write the failing tests for `CheckRows` and `Describe`:** row-level security, a restrictive policy and a row filter each give their problem; a partition attached, dropped, detached and truncated each change `Partitions`, and an insert does not.
- [ ] **Step 6: Implement,** and run `go test -race ./internal/rowcount/ ./internal/cdc/`. Expected: PASS.
- [ ] **Step 7: Commit** "Count a Postgres table in short pieces".

### Task 4: Counting in Snowflake

**Files:**
- Create: `internal/sink/counting.go`
- Modify: `internal/sink/{engine,resync}.go`, `internal/snowflake/{names,sql}.go`
- Test: `internal/sink/counting_account_test.go`, `internal/snowflake/{names,sql}_test.go`

**Interfaces:**
- Produces:
  - `snowflake.CountedTable(warehouseTable string) string`: `_CHANGEPORT_COUNTED_` and its `TableKey`
  - `(*Session) countRows(ctx context.Context, warehouseTable string) (rows int64, at Position, err error)`: the rows whose `_CHANGEPORT_DELETED` is not true, and the position, in one statement
  - `type keyRange struct{ After, To string }` (an empty end is open), `(*Session) countRanges(ctx context.Context, warehouseTable, column string, ranges []keyRange) (rows []int64, at Position, err error)`
  - `(*Session) saveCounted(ctx context.Context, warehouseTable string) error`, `(*Session) dropCounted(ctx context.Context, warehouseTable string) error`
  - `(*Session) hidesRows(ctx context.Context, warehouseTable string) (policy string, err error)`: a row access policy on the table, or a masking policy on `_CHANGEPORT_DELETED`
  - `(*Engine) holdTable(d Destination, warehouseTable string) (release func())`: until released, no batch, truncate or replace of the table commits

- [ ] **Step 1: Write the failing account tests:** `TestARowCountBelongsToItsPosition` counts 30 times while batches land, and each count is the one its position gives; `TestRangesAddUpToTheCount`, for number, UUID and date keys with the outer ranges open; `TestDeletedRowsDoNotCount`.
- [ ] **Step 2: Write the failing account tests for the copy:** `TestTheSavedCopyKeepsWhatWasCounted`, where a resync replaces the table and the copy keeps the old rows; saving again replaces the copy; it is transient, without Time Travel; `TestNothingLandsWhileTheTableIsHeld`, in both modes, for a batch, a truncate and a replace.
- [ ] **Step 3: Write the failing tests for what is left behind:** a table taken out of the destination loses its saved copy with its offsets (`forgetUndelivered`), and `dropOrphanCopies` leaves saved copies alone. The SQL a customer runs once they deleted the destination drops each table's saved copy too, `IF EXISTS`. A row access policy and a masking policy are each named.
- [ ] **Step 4: Run them** with `just snowflake-test -run '<names>'`. Expected: FAIL.
- [ ] **Step 5: Implement,** and run them again. Expected: PASS.
- [ ] **Step 6: Commit** "Count a warehouse table with its position, and save a copy of it".

### Task 5: One run for one table

**Files:**
- Create: `internal/sink/checkrun.go`
- Modify: `internal/sink/change.go`, `cmd/sink/main.go`
- Test: `internal/sink/{checkrun_test,checkrun_account_test}.go`

**Interfaces:**
- Consumes: Tasks 2 to 4
- Produces:
  - `Change.XID uint32`, from `source.txId`
  - `type postgresCount struct{ count rowcount.Count; shape rowcount.TableShape; from, until []int64 }`, shared by the source's destinations; `from` is the topic's offsets 10 minutes before, and `until` its ends once Kafka has everything the count saw, as Task 1 decided
  - `(*checker) countPostgres(ctx context.Context, d Destination, t DestinationTable) (*postgresCount, error)`
  - `type checkRun struct`, with `ready(at Position) bool`: whether Snowflake has everything the count saw, and `compare(ctx context.Context, session *Session) (comparison, error)`
  - `type comparison struct{ Postgres, Snowflake int64; At time.Time; Ranges []rangeDifference; Saved bool }`, `type rangeDifference struct{ After, To string; Postgres, Snowflake int64 }`
  - `type noResult struct{ Reason string; Soon bool }`, an error: the reason the console shows, and whether it is only tried again in an hour, without one
  - Flag `-allow-private-databases` of the sink, as the console's

The topic is read with a client of its own, `read_committed`, fetching at most 8 MiB at a time, from `from` to `P`. `c` adds a row and `d` takes one away; `r` and `u` count nothing, as a resync for another destination reads rows the table has; `t` ends the run. For a key of one number, UUID or date column, the ledger's changes are also added up by range: up to 100 ranges of about equal size, cut at pieces' ends.

- [ ] **Step 1: Write the failing tests of the arithmetic,** with kfake and a Snowflake stand-in: a match; 70 rows missing; 12 too many; both within one range; changes after `P` left out; a transaction the first piece saw but whose changes came to Kafka after `from` left out.
- [ ] **Step 2: Write the failing tests for runs without a result.** Each ends with its reason and changes nothing: a truncate; a resync asked for before the first count, between the counts, and by another destination of the source (which goes on); a changed primary key; a topic made again; a topic that no longer holds `from`; a wrong password; a database that does not answer; a policy in Postgres and one in Snowflake; 6 hours, and half of a 1 hour retention.
- [ ] **Step 3: Write the failing account test `TestADifferenceIsCountedTwice`:** a row deleted by hand in Snowflake gives a comparison with 1 missing in the right range, the copy saved before `compare` returns, and the second count of that range only. A row put back between the counts gives a match, the copy dropped, and one log line with both counts. A text key is counted twice as a whole and has no ranges.
- [ ] **Step 4: Write the failing test `TestTwoDestinationsShareAPostgresCount`:** Postgres is counted once.
- [ ] **Step 5: Implement,** and run `go test -race ./internal/sink/` and the account tests. Expected: PASS.
- [ ] **Step 6: Commit** "Compare a table's rows in Postgres and Snowflake".

### Task 6: When tables are checked, and what is kept

**Files:**
- Create: `internal/sink/{checkplan,checks}.go`
- Modify: `api/v1alpha1/snowflakedestination_types.go`, `internal/sink/{engine,catchup,streaming,supervisor,status}.go`, `cmd/sink/main.go`, then `just generate`
- Test: `internal/sink/{checkplan,checks,supervisor}_test.go`, `internal/sink/checks_account_test.go`

**Interfaces:**
- Produces:
  - `DestinationTableStatus.RowCheck *TableRowCheck`:

```go
type TableRowCheck struct {
	Result     string           // Match, Known or Differs; empty before the first
	Postgres   int64
	Snowflake  int64
	CheckedAt  *metav1.Time
	MatchedAt  *metav1.Time     // the last match
	FoundAt    *metav1.Time     // when the difference shown was confirmed
	Ranges     []RowCheckRange  // at most 10, the largest differences first
	SavedTable string
	Known      int64            // Snowflake's rows minus Postgres', since KnownSince
	KnownSince *metav1.Time
	Partitions string           // the digest
	Running    string           // Counting or Confirming, while a run is under way
	Percent    int32
	NotChecked string           // why the last attempt gave no result
	AttemptedAt *metav1.Time
	RequestedAt string          // the request the last attempt answered
}
```

  - `RowCheckRequestAnnotation = "changeport.io/row-check-requested"`: a JSON object of each table's `schema.name` to the request's time, as `ResyncRequestAnnotation` is
  - `type checkPlan struct` without I/O or a clock: `next(now time.Time) (table cdc.Table, ok bool)`, `ended(table cdc.Table, at time.Time, result bool)`
  - `(*checker) landed(ctx context.Context, session *Session, d Destination)`, which the engine calls after a catch-up while its session is open
  - `judge(before TableRowCheck, c comparison, partitions string, resyncedAt time.Time) TableRowCheck`, a pure function

Percent is the rows counted of Postgres' own estimate, at most 99, and is written once a minute at most.

- [ ] **Step 1: Write the failing table test of `judge`:**

| Before | Now | Result |
| --- | --- | --- |
| nothing | equal | Match |
| Match, digest A | 70 missing, digest A | Differs |
| Match, digest A | 310,000 more, digest B | Known, 310,000 |
| Known 310,000, digest B | 310,000 more, digest B | Known |
| Known 310,000, digest B | 309,999 more, digest B | Differs |
| Known 310,000, digest B | 400,000 more, digest C | Known, 400,000 |
| Differs, digest A | 70 missing, digest B | Differs |
| Differs or Known | equal | Match |
| Known 310,000 | equal, after a resync | Match, no known difference left |
| Known 310,000, digest B | 5 missing, digest B, after a resync | Differs |

- [ ] **Step 2: Write the failing tests of the plan,** with made-up times: a table is due as soon as its first copy or a resync landed, then daily; the one checked longest ago goes first; one counts Postgres at a time while others wait for Snowflake; an attempt without a result comes again after an hour; "Check now" goes first and has its table catch up at once; at a daily pace, a count starts so that it ends before the next catch-up, by the last count's time and half as much again, and at 15 minutes at any time; tables without changes are counted after another table's catch-up, and all together once a day without one. A paused, copying, resyncing, stopped or refused table is never due.
- [ ] **Step 3: Write the failing tests of the status:** a `NotChecked` keeps `Result`, `Ranges` and `FoundAt`; the digest is noted while the table is first copied; a restarted sink clears `Running` and runs again within the hour; 200 tables with 10 ranges each stay under 500 KB of JSON.
- [ ] **Step 4: Write the failing account tests:** `TestAFirstCopyIsCounted` in both modes; `TestAQuietDestinationWakesItsWarehouseOnce`, by the statements the driver sent; the saved copy goes 14 days after `FoundAt`, with a clock of the test's.
- [ ] **Step 5: Implement,** then `just generate`, `go test -race ./internal/sink/` and the account tests. Expected: PASS. Changes go on landing at the usual pace while a check runs, as the streaming tests show.
- [ ] **Step 6: Commit** "Check each table's rows daily, and at once when asked".

### Task 7: Access, the metric and the alerts

**Files:**
- Modify: `internal/provisioning/render.go`, `internal/provisioning/templates/customer-cluster.yaml.tmpl`, `internal/controller/{destination_metrics,customer_metrics}.go`, `api/v1alpha1/alertsettings_types.go`, `deploy/base/alerting/rules/snowflake-destinations.yaml`, `docs/{metrics-labels,alerts,runbook,snowflake}.md`, `site/content/docs/{alerts,snowflake}.md`, then `just generate golden`
- Test: `internal/provisioning/cdc_test.go`, `internal/controller/destination_metrics_test.go`, `internal/alerts/snowflake_test.go`

**Interfaces:**
- Consumes: `TableRowCheck` from Task 6
- Produces:
  - The sink's Role also reads `ConnectSourcesSecret`, and its policy opens the ports of the sources its destinations read, except to private ranges, and `SourceDatabaseNamespace` where the platform has one; both only for a customer with a Postgres destination
  - `changeport_destination_row_difference{tenant,destination,table}`: the rows that differ, always positive, only while the result is `Differs`
  - Alert `SnowflakeRowCountsDiffer` (customer, `severity: warn`), for the setting `DestinationRowCounts{Enabled}`, on by default, and `SnowflakeRowsLostOrExtra` (operator, `severity: page`), in one group, both without `for`

- [ ] **Step 1: Write the failing tests of the template:** a customer with a source on port 6432 and a destination has the port and the Secret; one with only a custom source's destination has neither.
- [ ] **Step 2: Write the failing tests of the metric:** there for `Differs` only; it stays while the destination is paused and when a later attempt was not checked; it ends with a match, when the table leaves the destination and when the destination is deleted. After the provisioner restarts it is there again with the first reconcile.
- [ ] **Step 3: Write the failing tests of the alerts** in `internal/alerts`: both fire in the same evaluation; the customer's off switch silences theirs only; one alert per destination, whose text has the number of tables and of rows, "1 table" and "1 row" included.
- [ ] **Step 4: Implement,** with a section for each alert in the runbook and the customer docs: what it means, what the saved copy is, and what a resync does to it. The docs also say what equal counts do not prove, and that a loss between the same two checks as a partition change stays hidden.
- [ ] **Step 5: Run** `just generate golden`, `just test`, `just site-check` and `just alerting-check`. Expected: PASS.
- [ ] **Step 6: Commit** "Alert when a table's row counts differ".

### Task 8: The console

**Files:**
- Modify: `api/openapi.yaml`, `internal/console/{destination_handlers,destinations,alert_handlers}.go`, `web/src/pages/destinations/DestinationPage.tsx`, `web/src/pages/alerts/` (the setting), `web/src/lib/alerts.ts`, `docs/snowflake.md` (The console's API), then `just generate`
- Create: `web/src/lib/rowcheck.ts`, `web/src/pages/destinations/RowCheck.tsx`
- Test: `internal/console/destination_handlers_test.go`, `web/src/lib/rowcheck.test.ts`, `web/src/pages/destinations/destinations.test.tsx`

**Interfaces:**
- Consumes: `TableRowCheck` and `RowCheckRequestAnnotation` from Task 6
- Produces:
  - `DestinationTableStatus.rowCheck` in the API, absent for a custom source, and `checkable`, whether an admin can check the table now
  - `POST /api/customer/destinations/{destination}/row-checks`, `checkDestinationTableRows`, for admins, audited, answering as `resyncDestinationTable` does
  - `rowCheckText(check: RowCheck | undefined, now: Date): { text: string; tone: "ok" | "running" | "problem" | "note" }`

- [ ] **Step 1: Write the failing tests of `rowCheckText`** with every row of the design's table "What the customer sees", word for word, and singular forms.
- [ ] **Step 2: Write the failing tests of the handlers:** a member is refused; a table that is paused, copying, resyncing or a custom source's says why; asking twice keeps one request; another table's request stays.
- [ ] **Step 3: Implement** with the skill `frontend-craft`. A difference opens to both counts, when they were taken, the ranges, the saved copy's name with what Snowflake bills for it, and "Resync table", which opens the existing dialog. "Not checked" shows the last result beside it.
- [ ] **Step 4: Check every state in the browser** with the skills `design-review` and `qa`: 320 to 1440 px, dark and light, keyboard, a table name of 63 characters and counts of 12 digits.
- [ ] **Step 5: Run** `just web-check` and `go test -race ./internal/console/`. Expected: PASS.
- [ ] **Step 6: Commit** "Show each table's row counts in the console".

### Task 9: The proof, end to end

**Files:**
- Create: `hack/snowflake-row-count-test.sh`
- Modify: `justfile`, `.github/workflows/ci.yml` (the destinations suite), `web/e2e/clerk/destinations.spec.ts`, `docs/snowflake.md` (Testing), `docs/PROJECT_PLAN.md`, the design's results

**Interfaces:**
- Consumes: everything above

- [ ] **Step 1: Write the suite for CI,** `just snowflake-row-count-test`, on a customer of its own: under steady writes to tables with integer, UUID, German text and two-column keys, "Check now" gives a match for each. A row deleted by hand in Snowflake and one added each give the right number and range, the saved copy, and both alerts with the same start time. A resync ends them. A partition dropped, detached, attached and truncated each give a known difference and no alert, and a row deleted by hand after that alerts. Row-level security turned on gives "not checked" with the policy to add.
- [ ] **Step 2: Run it on kind** with the images built from the branch. Expected: PASS twice in a row, and under 10 minutes for CI.
- [ ] **Step 3: No false alarm, by hand:** checks repeated for an hour under load, in both modes, while the sink, Kafka Connect and a broker are killed every few minutes. Expected: no confirmed difference, and no first count that differed either, by the sink's log.
- [ ] **Step 4: Load, by hand:** 20 million rows. Record the pieces' slowest and median time, the share of time busy (at most a quarter), the longest open transaction of the role (`pg_stat_activity`), and the sink's memory while changes land. Expected: within the Global Constraints and under 750 MiB.
- [ ] **Step 5: The browser test:** a match is shown, "Check now" runs, a difference opens and leads to the resync.
- [ ] **Step 6: Write the results** into the design and `docs/snowflake.md`, and the decision into `docs/PROJECT_PLAN.md`.
- [ ] **Step 7: Run everything:** `just lint`, `just test`, `just web-check`, `just site-check`, `just check-text`, `just shellcheck`, `hack/ci-changes-test.sh`, and the whole Snowflake suite once. Expected: PASS.
- [ ] **Step 8: Commit** "Prove the row counts end to end", then the review of the whole branch in a fresh `fresh-eyes-reviewer`.
