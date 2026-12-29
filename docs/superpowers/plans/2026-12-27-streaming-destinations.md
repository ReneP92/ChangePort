# Streaming destinations Implementation Plan (CHA-141)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A customer can choose streaming for a Snowflake destination, whose tables then follow the source within a minute, with an alert of its own when one does not.

**Architecture:** The sink keeps its catch-up of one table and its exactly-once merge. While streaming, a loop asks Kafka once a second where the topics end, and a schedule without I/O decides which tables start. Each warehouse table gets an offsets table of its own, so that merges stop waiting for each other. The provisioner exports which tables stream, so that the alert works while the sink is down.

**Tech Stack:** Go, franz-go, gosnowflake, controller-runtime, VictoriaMetrics and vmalert, React with Bun, Playwright.

**Spec:** [2026-12-27-streaming-destinations-design.md](../specs/2026-12-27-streaming-destinations-design.md)

## Global Constraints

- A table starts when it has something new and last started 15 s ago or more; Kafka is asked every second; at most 8 tables of a streaming destination at once, 2 in batch over all destinations, neither taking the other's turns.
- Passing failures: again after 5 s, doubling to a minute. Stopped tables: every 5 minutes, and at once after an admin's check, skip or change.
- Warehouse tables are transient, with 0 days of Time Travel while streaming and 1 in batch.
- While nothing changed, the sink sends Snowflake nothing.
- The alert `SnowflakeStreamBehind`: threshold 60 s by default and at least, `for: 30s`, evaluated and the provisioner scraped every 15 s.
- 15 minutes stays the default. The console neither offers nor accepts 60 seconds; the CRD still does, for the tests.
- The setup SQL's privileges do not grow. One sink per customer, from the one template.
- No em dashes (`just check-text`); no comments that narrate code; no hand edits of generated files (`just generate`, `just golden`).
- New metrics are described in `docs/metrics-labels.md`, in the task that adds them. Commits carry no agent attribution.
- The Snowflake test account has 50 credits a month: run its tests by name while working, and the whole suite once per task.

## Review Focus

1. The topic is made again while streaming: its offsets start over, and the table stops as in batch rather than waiting for the old offset (Task 4).
2. The source's database cannot be reached at all, so its slot is never read: the alert still fires, though the last reading said "not behind" (Task 6).
3. A warehouse table taken over from an earlier destination has 30 days of Time Travel: batch leaves them, as lowering them would delete the customer's history (Task 2).
4. The key is revoked with 200 tables waiting: all say why, and one sign-in every 5 minutes tries again, not 200 (Task 4).
5. A streaming destination with few changes a second: the status in Kubernetes is not written with every merge (Task 5).

---

### Task 1: Measure on Snowflake (throwaway)

**Files:**
- Create, never committed: `cmd/streamspike/main.go`
- Modify: the design, with the results

**Interfaces:**
- Produces: the numbers behind `gatherFor`, `streamingAtOnce` and the 0 days; Tasks 2 to 5 use the values here unless this task changes them

- [ ] **Step 1: Check the credits.** `go run ./cmd/snowflakesql -step run` with `SHOW RESOURCE MONITORS;` shows at least 5 of the month's 20 left, and no CI run or other test uses the account. Otherwise stop and say so.
- [ ] **Step 2: Make the tables** in a schema `RUN_STREAMSPIKE_<random>`: one of a million rows of about 1 KB with random text, transient with 0 days, cloned 49 times, and one of ten million. Each gets an offsets table with a lock row.
- [ ] **Step 3: Run rounds** with the sink's own statements (`Load`, `Merge`), each table 10 changes a second, half inserts and half updates of random keys. Record the median and slowest time from change to commit for 1, 8, 20 and 50 tables, 8 sessions at once, 5 minutes each; then 8 tables gathering 5, 15 and 30 s, with the bytes each MERGE wrote (`GET_QUERY_OPERATOR_STATS`); then the table of ten million alone.
- [ ] **Step 4: Check side by side merges:** in `QUERY_HISTORY`, transactions of different tables overlap and `TRANSACTION_BLOCKED_TIME` stays 0.
- [ ] **Step 5: Check a stream and a dynamic table** (target lag 1 minute) on a 0-day table: both still give every change after 10 minutes of merges.
- [ ] **Step 6: Check the statements this plan relies on,** as the destination's role: `CREATE TRANSIENT TABLE ... LIKE`, `ALTER TABLE ... SET DATA_RETENTION_TIME_IN_DAYS`, and the cleanup block of Task 2, which must also work with the warehouse suspended.
- [ ] **Step 7: Read the metering** (`WAREHOUSE_METERING_HISTORY`), compute and cloud services apart, then drop the schema and the program.
- [ ] **Step 8: Write the results into the design. Gate:** stop and bring them to the user when 20 tables do not stay within a minute, when merges block each other, or when a stream or a dynamic table fails without Time Travel, as going without it was their decision.

### Task 2: An offsets table per warehouse table, and transient tables

**Files:**
- Modify: `internal/snowflake/{names,checks,sql}.go`, `internal/sink/{warehouse,resync,catchup,engine,evolve}.go`, `docs/snowflake.md`
- Test: `internal/snowflake/{names_test,sql_test,account_test}.go`, `internal/sink/{warehouse_test,resync_account_test,engine_test}.go`

**Interfaces:**
- Produces:
  - `Names.OffsetsPrefix string` (`_CHANGEPORT_OFFSETS_<NAME>_<ID>_`) in place of `Names.Offsets`; `func (n Names) OffsetsTable(warehouseTable string) string`, the prefix and `TableKey`; `func TableKey(warehouseTable string) string`, the first 12 hex digits of its SHA-256 in upper case, as a topic's name may be too long to append
  - `OpenSession(ctx context.Context, db *sql.DB) (*Session, error)`, and `func (s *Session) take(names snowflake.Names, warehouseTable string)`, after which every statement uses that table's offsets table, a copy's rows included
  - copies named `_CHANGEPORT_RESYNC_<TableKey>_<attempt>`, so that `dropOrphanCopies` of one table lists only its own; `offsetsRow.attempt()` stays the attempt alone
  - `func (s *Session) prepare(ctx context.Context, warehouseTable string, retentionDays int) (added []string, err error)`: creates the offsets table and lock row, sets the retention, reads the added columns; `Engine` remembers it by destination and table until the table's catch-up fails or `retentionDays` changes, beside `verified`
  - `func (s *Session) forgetUndelivered(ctx context.Context, names snowflake.Names, delivered []string) error`, in place of `forgetAttempts`: once per engine and change of its tables, not per catch-up
  - `Destination.retentionDays() int`: 1 until Task 5 adds streaming

Every table the sink creates is `CREATE TRANSIENT TABLE`; offsets tables and copies always have 0 days, and offsets tables a comment naming their table. `prepare` sets a warehouse table to 0 days when asked for 0, and to 1 only when it has 0, so that it never shortens a customer's own setting in batch. `OffsetsColumns` and its `ALTER TABLE` go, as test destinations are set up again.

The checks create and drop a transient `_CHANGEPORT_CHECK_TABLE` instead of the offsets table. The cleanup SQL ends with one block on one line, as `cmd/snowflakesql` splits at line ends, that runs `SHOW TABLES LIKE` for the prefix (with `_` escaped) and drops each table found.

- [ ] **Step 1: Write the name and SQL tests:** `OffsetsTable("ORDERS")` differs from `OffsetsTable("orders")` and has at most 255 characters for a topic of 200; `CleanupSQL` holds the prefix and no table names.
- [ ] **Step 2: Write `TestTablesMergeSideBySide`** (account): a transaction holding ORDERS' lock does not delay a merge into CUSTOMERS, and does one into ORDERS.
- [ ] **Step 3: Write `TestWarehouseTablesAreTransient`** (account), reading `SHOW TABLES`: `kind` is `TRANSIENT` after the first load and after a resync that makes the table; retention is 1 in batch, 0 when asked for 0, 1 when asked for 1 again; a permanent table with 30 days keeps them in batch.
- [ ] **Step 4: Write `TestOneTablesResyncLeavesAnothersCopy`** (account): with copies of two tables under way, a new request for one drops only its own old copy; removing the other from the destination drops the other's.
- [ ] **Step 5: Run them;** they fail to compile. Implement, and adapt the tests that name the one offsets table, `TestOlderOffsetsTablesGainTheirColumns` going.
- [ ] **Step 6: Run the cleanup SQL** against the account after a destination of two tables: neither the role nor any `_CHANGEPORT_OFFSETS_` table of it remains, and the warehouse tables do.
- [ ] **Step 7: `just snowflake-test` and `just test` pass.** Update "How it runs" and "Resyncing a table" in `docs/snowflake.md`; commit: `Give each warehouse table its own offsets table (CHA-141)`.

### Task 3: When a table starts

**Files:**
- Create: `internal/sink/schedule.go`, `internal/sink/schedule_test.go`

**Interfaces:**
- Produces, used only from the streaming loop's goroutine:

```go
const (
	streamingAtOnce   = 8
	gatherFor         = 15 * time.Second // 5 until Task 1 measured its cost
	retryFirst        = 5 * time.Second
	retryAtMost       = time.Minute
	retryStoppedEvery = 5 * time.Minute
)

type outcomeKind int

const (
	caughtUp outcomeKind = iota
	failed
	stopped
	signInRefused // of the account, which stops every table
)

// outcome is how a table's start ended. next is where it got to in each
// partition, and again says its resync has more to do now.
type outcome struct {
	kind  outcomeKind
	next  []int64
	again bool
}

func (s *schedule) keep(tables []cdc.Table)
func (s *schedule) observe(ends map[cdc.Table][]int64, now time.Time) (upToDate []cdc.Table)
func (s *schedule) due(now time.Time) []cdc.Table
func (s *schedule) finished(table cdc.Table, o outcome, now time.Time)
func (s *schedule) startNow(tables ...cdc.Table)
func (s *schedule) running() int
```

A table waits when an end differs from its `next`, in either direction, or their counts differ; a topic that does not exist has no ends and never waits. A new table is due at once. `due` marks what it returns as running, never returns a running table, and fills up to `streamingAtOnce`, longest waiting first. `startNow` skips every delay but not a run under way, after which the table starts again.

- [ ] **Step 1: Write `TestSchedule`,** a table of steps and what `due` gives:

| Case | Want |
| --- | --- |
| new table, no ends yet | due at 0 s |
| caught up to 10, end 10 for an hour | never due, in `upToDate` each time |
| quiet for an hour, end 11 | due at once |
| end moves every second, started at 0 s and finished at 2 s | next due at 15 s |
| the same, finished at 20 s | due at 20 s |
| failed 6 times | waits 5, 10, 20, 40, 60, 60 s; a caught-up start resets it |
| stopped, end moves | due after 5 minutes, not before |
| stopped, then `startNow` | due at once |
| `startNow` while running | due once it finished |
| end 3 after catching up to 10 (topic made again) | due |
| 2 partitions after 1 | due |
| 12 tables waiting since 1 to 12 s ago | the 8 oldest; each finish lets the next one in |
| `signInRefused` with 200 waiting | 1 due after 5 minutes; when it catches up, 8 at once |
| `again` | due at once, whatever the 15 s |
| removed by `keep` while running, then finished | gone |

- [ ] **Step 2: Implement** until `go test ./internal/sink -run Schedule` passes; commit: `Decide when a streaming table starts (CHA-141)`.

### Task 4: The streaming loop

**Files:**
- Create: `internal/sink/stream.go`, `internal/sink/stream_test.go`
- Modify: `internal/sink/{engine,catchup}.go`, `internal/snowflake/account.go` (idle connections)
- Test: `internal/sink/stream_account_test.go`

**Interfaces:**
- Consumes: Task 2's `take` and `prepare`; Task 3's `schedule`
- Produces:
  - `Destination.Streaming bool`, and `Destination.Attention string`, which changes when an admin checks, skips or changes something
  - `Engine.Run` with the same signature, which runs `runBatch` (today's loop) or `runStreaming` until `latest` says the other mode, each finishing what is under way first
  - `func listEnds(ctx context.Context, admin *kadm.Client, topics []string) (map[string][]int64, error)`, one `ListCommittedOffsets`
  - `tableCatchUp.run(ctx, full bool) (outcome, error)`
  - `Engine.StreamingBytes int64`, `DefaultStreamingBytes = 128 << 20`, a `semaphore.Weighted` shared by all streaming destinations

```go
// stream runs a streaming destination's tables. ends and start are fields
// so that its test needs no Snowflake.
type stream struct {
	schedule schedule
	every    time.Duration
	ends     func(context.Context) (map[cdc.Table][]int64, error)
	start    func(context.Context, DestinationTable) outcome
}
```

How the parts fit:

- **A start** opens a session from the pool, takes the table, lists its topic with `listTopics`, and runs `tableCatchUp` with one attempt, as the schedule does the waiting. The database's pool keeps 8 idle connections, so sessions are reused and a quiet destination's close by themselves.
- **Fewer statements:** `prepare` reads a table's rows once and again only after it started a resync, the run takes its position from them, and the rows are read at the end only when a resync is under way.
- **A failed `listEnds`** changes nothing and is logged; the tables' caught-up times then stop, which the alert sees.
- **Woken,** the loop compares each table's part of `resyncSignature` and the destination's `Attention`, and calls `startNow` for the tables that changed, or for all stopped ones.
- **Memory:** a streaming start holds 8 MiB and fills batches up to that. When its first batch was full, it asks for 56 MiB more with `TryAcquire`, so it never waits while holding, and then fills batches of 64 MiB. Its Kafka client fetches at most 8 MiB at once.

- [ ] **Step 1: Write the loop's tests** with fake `ends` and `start`, `every` 10 ms:
  - `TestAStreamStartsOnlyTablesWithSomethingNew`
  - `TestASlowTableDoesNotHoldUpOthers`: one start blocks; another table with changes starts three times meanwhile
  - `TestAStreamFinishesWhatIsUnderWayBeforeBatch`: with `Streaming` turned off during a start, `Run` waits for it, then catches every table up at once
  - `TestAnAdminsChangeTriesStoppedTablesAtOnce`
  - `TestAnUnansweringKafkaStartsNothing`
  - `TestARefusedSignInStopsEveryTableAndIsTriedOnce`: 200 tables report Stopped with the reason, and the next sign-in is one, 5 minutes later
- [ ] **Step 2: Implement the loop;** `go test -race ./internal/sink -run 'Stream|Admins|Kafka'` passes.
- [ ] **Step 3: Write the account's tests,** on the simulated source:
  - `TestAStreamLandsTheSourcesRows`: changes every 200 ms for a minute into two tables end equal to the source
  - `TestAStreamKilledBetweenAnyTwoStepsLandsTheSame`, as the batch test does through `step`
  - `TestAQuietStreamAsksSnowflakeNothing`: 30 s after the last merge, the user's `QUERY_HISTORY` has nothing newer; the next change lands
  - `TestSwitchingModesLandsTheSame`: batch, streaming, batch, streaming, while changes arrive
  - `TestATopicMadeAgainStopsAStreamingTable`
  - `TestAResyncFinishesWhileStreaming`, with no change arriving after the source's copy
- [ ] **Step 4: Implement the start** until they pass; every batch test still does.
- [ ] **Step 5: Write `TestStreamingTablesShareTheirMemory`:** with a `StreamingBytes` of 128 MiB and 10 starts, at most 128 MiB are ever held, one start gets 64, and none waits while holding.
- [ ] **Step 6: Commit:** `Catch tables up as their changes arrive (CHA-141)`.

### Task 5: The setting

**Files:**
- Modify: `api/v1alpha1/snowflakedestination_types.go`, `internal/sink/{supervisor,metrics,status}.go`, `cmd/sink/main.go`, `internal/controller/snowflakedestination.go`, `hack/snowflake-lib.sh`, `docs/metrics-labels.md`
- Create: `internal/sink/reports.go`
- Test: `internal/sink/{supervisor_test,reports_test}.go`, `internal/controller/{snowflakedestination,snowflakedestination_validation}_test.go`

**Interfaces:**
- Consumes: `Destination.Streaming`, `Destination.Attention`
- Produces:
  - `SnowflakeDestinationSpec.Mode string` (`mode`, `Batch` or `Streaming`, `Batch` by default); `v1alpha1.ModeBatch`, `v1alpha1.ModeStreaming`; `func (d *SnowflakeDestination) Streaming() bool`
  - `Destination.retentionDays()` is 0 while streaming
  - `Attention`: the generation and `status.checks.requestedAt`
  - `changeport_sink_interval_seconds` is 0 while streaming, and `changeport_sink_next_catch_up_timestamp_seconds` absent; a table's caught-up time also moves with each check that finds nothing new
  - `func newPacedReporter(r Reporter, every time.Duration) *pacedReporter`: passes on a changed state, message, stop or resync at once, and otherwise adds up a table's merges and writes them every 15 s; `flush(ctx, now)` runs in the streaming loop and when it ends
  - `start_snowflake_destination` takes `streaming` where it takes the seconds

- [ ] **Step 1: Write the validation test:** no mode reads back as `Batch`; `Fast` is refused; a streaming destination keeps its `intervalSeconds`.
- [ ] **Step 2: Write the supervisor's tests:** `TestAChangedModeWakesTheEngine`; `TestACheckWakesAStreamingEngine`; the sink's own status reports still wake nothing.
- [ ] **Step 3: Write `TestReportsArePaced`:** 20 merges of 5 rows within 10 s write once, with the rest at 15 s, and 100 rows in all; a stop writes at once and carries the rows so far; `flush` at the end loses none.
- [ ] **Step 4: Extend `TestAStoppedDestinationsMetricsGo`** by a switch to streaming, which drops the next catch-up and sets the interval to 0.
- [ ] **Step 5: Implement,** the Ready message reading "The changes of ... merge as they arrive."; `just generate`; `go test -race ./internal/sink ./internal/controller` passes.
- [ ] **Step 6: Commit:** `Add streaming to a destination's resource (CHA-141)`.

### Task 6: The alert

**Files:**
- Create: `deploy/base/alerting/rules/snowflake-streaming.yaml`
- Modify: `internal/controller/{destination_metrics,customer_metrics,snowflakedestination}.go`, `api/v1alpha1/alertsettings_types.go`, `internal/delivery/delivery.go`, `internal/console/delivery.go`, `deploy/base/alerting/rules/snowflake-destinations.yaml`, `deploy/base/victoria-metrics/scrape.yaml`, `docs/{alerts,metrics-labels,runbook}.md`, `site/content/docs/alerts.md`, and where the rule files are listed
- Test: `internal/controller/{snowflakedestination,customer}_test.go`, `internal/alerts/snowflake_test.go`, `internal/delivery/delivery_test.go`

**Interfaces:**
- Consumes: `Streaming()`
- Produces:
  - `changeport_destination_streaming{tenant,destination,source}`: 1 for each streaming destination that lands; `source` is empty for a custom source
  - `changeport_destination_table_streaming{tenant,destination,table,topic}`: 1 for each of its tables that should follow its source, so not one refused, stopped, being copied for the first time or resynced. Both come from the provisioner, as the sink's own series go when it does
  - `func delivery.Loading(status v1alpha1.DestinationTableStatus, source *v1alpha1.PostgresSource, table cdc.Table) bool`, moved from `internal/console`
  - `AlertSettingsSpec.DestinationStreamBehind` (`destinationStreamBehind`): `Enabled`, `Seconds` from 60 to 86400, 60 by default; `changeport_alert_threshold{alert="SnowflakeStreamBehind"}`

The alert is the highest per destination of three ages, in seconds, against the threshold, only for tables in `changeport_destination_table_streaming` that caught up since their destination was made:

1. the lag's age (`changeport_consumergroup_lag_seconds`) where messages wait and the measurement is under 5 minutes old;
2. the time since the last catch-up, unless the lag is a measured 0, both as in `SnowflakeTableBehind`;
3. for the destination's `source`: `changeport_source_behind_seconds` and the time since `changeport_source_slot_checked_timestamp_seconds`, added, while the source's phase is `Snapshotting`, `Streaming` or `Failed`.

The third carries `reason="source"` and the others `reason="destination"`, which the summary words differently. `SnowflakeTableBehind` leaves out tables that caught up of destinations in `changeport_destination_streaming`.

- [ ] **Step 1: Write the metrics' test:** a streaming destination with tables Merging, Pending, Loading, Stopped, Refused and resyncing has the table series for the first two; none when paused, in batch or deleted.
- [ ] **Step 2: Write `TestStreamBehindRuleAgainstVictoriaMetrics`**, threshold 60:

| Staged | Fires |
| --- | --- |
| oldest message 90 s old | yes |
| oldest message 40 s old | no |
| no sink series for 2 minutes, oldest message 90 s old | yes |
| not caught up for 90 s, no lag measured | yes |
| not caught up for an hour, lag a measured 0 | no |
| source behind 90 s, nothing waits | yes, reason source |
| source behind 0, its slot last read 90 s ago | yes, reason source |
| the same with the source Stopped | no |
| no table series (paused, stopped, copying) | no |
| batch destination, 90 s | no |
| never caught up, landing for 2 hours | only `SnowflakeTableBehind` |

- [ ] **Step 3: Write the settings' test:** 59 seconds is refused, 60 the default; turned off, no threshold.
- [ ] **Step 4: Implement,** the new group with `interval: 15s` and the `changeport-provisioner` job with `scrape_interval: 15s`. `just generate`, `just platform-check`, `hack/usage-test.sh` and `go test ./internal/alerts ./internal/controller ./internal/delivery ./internal/console` pass.
- [ ] **Step 5: Describe** the metrics, the alert, its runbook entry and the customer's page; commit: `Alert when a streaming table falls behind (CHA-141)`.

### Task 7: The rule and the console's API

**Files:**
- Modify: `internal/delivery/delivery.go`, `internal/console/{delivery,topology,destination_handlers,alert_handlers}.go`, `internal/snowflake/paces.go`, `api/openapi.yaml`
- Test: `internal/delivery/delivery_test.go`, `internal/console/{delivery,topology,destination_handlers,alert_handlers}_test.go`

**Interfaces:**
- Consumes: Task 6's setting and `delivery.Loading`
- Produces:
  - `delivery.Table.Streaming bool`, `StreamThreshold time.Duration`, `Resyncing bool`, and `delivery.Lag.Oldest time.Duration`
  - `snowflake.Paces` without 60 seconds; `snowflake.StreamingCreditsPerMonth = 730`
  - API: `DestinationMode` (`Batch`, `Streaming`); `mode` on `Destination` (required), `NewDestination` and `DestinationChange` (optional); `DestinationOptions.streaming.creditsPerMonth`; `TableDelivery.streaming`, without `nextCatchUpAt` while true; `AlertThresholds.destinationStreamBehind`

A streaming table that caught up once is Late when its oldest message is older than `StreamThreshold`, or its last catch-up is and it is not known to have nothing waiting; never while loading or resyncing. One that never caught up is Late as in batch, with a pace of 0. The other states keep their order.

- [ ] **Step 1: Extend `TestJudge`,** the base streaming with a `StreamThreshold` of 60 s, caught up 3 s ago:

| Case | Want |
| --- | --- |
| base | UpToDate |
| 240 wait, oldest 8 s | Waiting |
| 240 wait, oldest 61 s | Late |
| caught up 61 s ago, no lag | Late |
| caught up 61 s ago, a lag of 0 measured 10 s ago | UpToDate |
| 240 wait, oldest 10 minutes, resyncing | Waiting |
| the same, loading | Starting |
| source behind, nothing waits | SourceBehind |
| never caught up, landing for 5 minutes | Starting |
| never caught up, landing for 31 minutes | Late |
| batch, 240 wait, oldest 10 minutes | Waiting |

- [ ] **Step 2: Implement `Judge`;** the batch cases stay as they are.
- [ ] **Step 3: Write the handlers' tests:** create and change with `mode`; `intervalSeconds: 60` is refused with "Choose one of the paces, from every 5 minutes to once a day."; a change to streaming keeps the stored pace, and one back to batch uses it; `mode: "Fast"` answers 400; the audit entry names the mode.
- [ ] **Step 4: Implement,** `just generate`, `go test -race ./internal/console ./internal/delivery ./internal/snowflake` passes; commit: `Offer streaming in the console's API (CHA-141)`.

### Task 8: The console

Load `frontend-craft` first, and `design-review` and `qa` before handing off.

**Files:**
- Create: `web/src/pages/destinations/pace.ts`, `web/src/pages/destinations/pace.test.ts`
- Modify: `web/src/pages/destinations/{NewDestination,DestinationPage}.tsx`, `web/src/lib/{delivery,alerts}.ts`, `web/src/pages/alerts/AlertsPage.tsx`
- Test: `web/src/lib/delivery.test.ts`, `web/src/pages/destinations/destinations.test.tsx`, `web/src/pages/alerts/alerts.test.tsx`

**Interfaces:**
- Consumes: Task 7's API
- Produces: `paceChoices(options: DestinationOptions): PaceChoice[]`, streaming first; `paceChange(value: string): Pick<DestinationChange, "mode" | "intervalSeconds">`; `paceValue(d: Destination): string`, `"streaming"` or the seconds

Copy:

- Choice: **Streaming**, "Changes land as they arrive. About 730 credits a month for a source busy around the clock, less if it has quiet hours."
- Shown once streaming is selected in the wizard, and in a confirmation before the page switches to it: "Snowflake keeps no earlier versions of a streaming table, so it cannot undo a mistake made in Snowflake. A resync copies the table again from its source, without the rows deleted there or messages Kafka no longer has."
- Alert setting: **A streaming table is behind**, "When a table of a streaming destination, or the source it follows, is behind for longer than", in minutes from 1.

- [ ] **Step 1: Write the tests of `deliveryText`:** Waiting while streaming, 240 and 8 s, reads "About 240 changes landing, oldest 8 seconds" without a detail; Late reads as in batch; `failingSince` still shows.
- [ ] **Step 2: Write the tests of the choices,** of the wizard sending `mode`, of the page asking before streaming but not before batch, and of a failed change leaving the shown pace as it was.
- [ ] **Step 3: Implement;** `just web-check` passes.
- [ ] **Step 4: Check in a browser** the wizard, the page, its confirmation and the alert settings at 1280 and 375 pixels, light and dark, with every state. Commit: `Choose streaming in the console (CHA-141)`.

### Task 9: Proven on kind

**Files:**
- Create: `hack/snowflake-streaming-test.sh`
- Modify: `hack/snowflake-exactly-once-test.sh`, `hack/e2e.sh`, `hack/ci-changes.sh`, `hack/ci-changes-test.sh`, `justfile`, `web/e2e/clerk/destinations.spec.ts`, and the sink's memory comment in `internal/provisioning/templates/customer-cluster.yaml.tmpl`

- [ ] **Step 1: Run the exactly-once test in both modes at once:** batch until the first kill, then streaming for the second kill, Connect, the broker and the refused connections, with switches to batch and back while the writer runs. Every row still compares equal.
- [ ] **Step 2: Write the streaming test,** each part printing its numbers:
  - **steady load:** 5 tables, a change a second each for 5 minutes; a query every 2 s sees every change within 60 s of its commit in Postgres (`_CHANGEPORT_SYNCED_AT` is when its merge began, which is too early); prints the median and the slowest;
  - **quiet:** no query of the destination's user for 2 minutes after the last change;
  - **backlog:** the sink scaled to 0 while 2 million rows go into 4 tables, then back; the tables end equal and the container's peak working set stays under 850 MiB. Over it, lower `DefaultStreamingBytes` before raising the container's limit;
  - **stopped table:** a column the warehouse table cannot take stops one table; it is tried every 5 minutes, and at once after a check is requested;
  - **alert** (`ALERTS=1`): the sink scaled to 0, and apart from it the source's role `NOREPLICATION`: vmalert has `SnowflakeStreamBehind` firing within 3 minutes of the change's commit; a sink's restart and a paused source fire nothing within 4.
- [ ] **Step 3: Extend the browser test:** choose streaming in the wizard, see a change land and "Up to date", switch to 15 minutes and back through the confirmation. Its batch parts use 5 minutes or streaming in place of the minute.
- [ ] **Step 4: Run each three times.** The destinations suite in CI gets the steady load, quiet and stopped parts, not the backlog or the alert. Measure the suite's credits, and stop to ask if it passes 0.6 a run (0.35 today). Commit: `Prove streaming on kind (CHA-141)`.

### Task 10: Measured cost, and written down

**Files:**
- Modify: `docs/{snowflake,console,alerts,PROJECT_PLAN}.md`, `site/content/docs/{snowflake,alerts}.md`, `internal/snowflake/paces.go`

- [ ] **Step 1: Measure an hour** under Task 9's steady load, and one with a change every 10 minutes, on the test account: compute and cloud services from `WAREHOUSE_METERING_HISTORY`, about 1.5 credits. Read `TABLE_STORAGE_METRICS` afterwards for what the merges left.
- [ ] **Step 2: Put the measured numbers** in `StreamingCreditsPerMonth`, the console's text and the docs, saying what they were measured with. No page names a speed the test did not show.
- [ ] **Step 3: Update the docs:** "The sink", "Cost", "Whether a table has everything" and "Testing" in `docs/snowflake.md`; for customers how to choose, what streaming costs and what Time Travel they give up; in the project plan the decision, and that history tables wait for a customer to ask.
- [ ] **Step 4: Run every check:** `just lint test`, `just web-check`, `just site-check`, `just check-text`, `just shellcheck`, `hack/ci-changes-test.sh`, `just snowflake-test`, and `just e2e` for `destinations`, `sources`, `cdc` and `alerts`.
- [ ] **Step 5: Have a `fresh-eyes-reviewer` review the branch,** with the Review Focus above; fix what is confirmed, and commit: `Document streaming destinations (CHA-141)`.
