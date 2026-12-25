# Destination delivery status Implementation Plan (CHA-122)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Within a minute of a change in the source, the console says whether each warehouse table has everything, and if not, how much waits and since when.

**Architecture:** The source controller tells from the replication slot whether a Postgres source keeps reading, the Kafka agent's lag tells what waits for each destination, and the sink says when it next catches up. One Go function, `delivery.Judge`, turns these into a state for the page, the list and the map; the alert's expression follows the same rule.

**Tech Stack:** Go, controller-runtime, franz-go, Debezium 3.7, VictoriaMetrics and vmalert, React with Bun, Playwright.

**Spec:** [2026-12-25-destination-delivery-design.md](../specs/2026-12-25-destination-delivery-design.md)

## Global Constraints

- Heartbeat 10 s; slot check 15 s, again after 5 s while a position is unconfirmed; behind after 20 s unconfirmed.
- Agent lag every 15 s; scrape of `kafka-agent` and `changeport-sink` every 15 s; a measurement over 45 s old is unknown.
- Default thresholds stay: 1800 s for tables, 900 s for sources; alerts keep `for: 5m`.
- Nothing new reads Snowflake.
- No em dashes (`just check-text`); no comments that narrate code; no hand edits of generated files (`just generate`, `just golden`).
- New metrics are described in `docs/metrics-labels.md`, which `internal/alerts` checks, in the task that adds them.
- Commits carry no agent co-author line.

## Review Focus

1. The provisioner restarts: a healthy source is not called behind, and a stuck one stays behind (Task 2).
2. The database fails over or is restored to an earlier WAL position: the source is judged afresh, not behind for hours (Task 2).
3. Several customers' databases don't answer: other sources' checks still run on time (Task 2).
4. The agent runs but can't measure one group: its table is Unknown, not up to date on an old zero (Tasks 3 and 5).
5. A destination is deleted and made again under the same name: nothing of the earlier one's shows (Task 6).

---

### Task 1: The heartbeat, every 10 seconds

**Files:**
- Modify: `internal/provisioning/templates/customer-cluster.yaml.tmpl:1196,1283-1285`, `docs/cdc.md` (Heartbeat; the signal race)
- Test: `internal/provisioning/cdc_test.go` (the connector's configuration, near line 561)

**Interfaces:**
- Produces: connectors with `heartbeat.interval.ms: 10000`

- [ ] **Step 1: Count lost copy signals at 60 seconds.** With a script in the scratchpad, on a source on kind, add a table, wait until its snapshot is Done and remove it, 30 times. Record the copies that failed or took over 5 minutes, and the count of `ConcurrentModificationException` in the Connect worker's log.
- [ ] **Step 2: Expect the new interval.** In the configuration test, want `"heartbeat.interval.ms": 10000`. Run `go test ./internal/provisioning -run CDC`; it fails with 60000.
- [ ] **Step 3: Change the template** and its two comments ("a message a minute", "every minute"), then `just golden`. The test passes.
- [ ] **Step 4: Repeat Step 1 at 10 seconds** after `just dev-up`. **Gate:** with over 2 more failed or lost copies than at 60 seconds, stop and bring the numbers to the user, as the design rests on this interval.
- [ ] **Step 5: Write both counts into `docs/cdc.md`** and commit: `Beat every source's heart every 10 seconds (CHA-122)`.

### Task 2: Whether a Postgres source keeps reading

**Files:**
- Create: `internal/controller/readpositions.go`, `internal/controller/readpositions_test.go`
- Modify: `internal/cdc/slot.go`, `api/v1alpha1/postgressource_types.go` (`SlotStatus`), `internal/controller/postgressource.go`, `internal/controller/source_metrics.go`, `cmd/provisioner/main.go:449`, `docs/metrics-labels.md`
- Test: `internal/cdc/postgres_test.go`, `internal/controller/postgressource_test.go`, `internal/controller/schemachanges_test.go`

**Interfaces:**
- Produces:
  - `cdc.SlotState.WALEnd int64`, `cdc.SlotState.Confirmed int64`: `pg_wal_lsn_diff(<lsn>, '0/0')::bigint` of `pg_current_wal_lsn()` and `confirmed_flush_lsn` (0 when null), in the existing query
  - `SlotStatus.WALEnd int64` (`walEnd`) and `SlotStatus.BehindSince *metav1.Time` (`behindSince`): set while the source is behind; changes since then may not be in Kafka
  - metric `changeport_source_behind_seconds{tenant,source}`: `checkedAt - behindSince`, 0 while not behind
  - `PostgresSourceReconciler.SchemaInterval time.Duration`: one minute, which `schemaLooks` uses instead of `SlotInterval`

```go
const (
	confirmWithin = 20 * time.Second
	recheckAfter  = 5 * time.Second
	maxPositions  = 64
)

// observe adds a reading to a source's positions. It returns since when the
// source is behind, zero while it is not, and whether an earlier position is
// unconfirmed, though not yet for confirmWithin.
func (p *readPositions) observe(source types.UID, last *v1alpha1.SlotStatus, state cdc.SlotState, now time.Time) (behindSince time.Time, recheck bool)
func (p *readPositions) forget(source types.UID)
```

`observe` drops the positions `Confirmed` has reached, keeping the time of the latest as the last confirmed, and then adds `{now, WALEnd}`. The source is behind when the oldest position left is `confirmWithin` old or more; `behindSince` is then the last confirmed time, or without one `last.BehindSince`, or the oldest position's time. Without positions in memory it starts from `last` (`CheckedAt`, `WALEnd`). When `WALEnd` is below the newest position's, or the slot doesn't exist, it starts over. Past `maxPositions` it drops every second one, but never the oldest or the newest.

- [ ] **Step 1: Write `TestReadPositions`**, a table of readings `{at seconds, walEnd, confirmed}` and what the last one gives:

| Case | Readings | Want |
| --- | --- | --- |
| keeps reading | (0,100,90) (15,200,100) (30,300,200) | not behind, no recheck |
| confirms a little late | (0,100,100) (15,200,100) (30,300,100) | not behind, recheck |
| stopped | the same, then (35,300,100) | behind since 0 |
| reads again | the same, then (50,400,300) | not behind |
| idle database | (0,100,100) (15,100,100) (60,100,100) | not behind |
| restored to an earlier position | (0,900,900) (15,100,50) | not behind |
| slow | positions every 15 s for an hour, confirmed half an hour behind | behind since 1800 s ago, within 120 s |

- [ ] **Step 2: Write `TestReadPositionsAfterARestart`** with an empty `readPositions` and `last = {CheckedAt: 0, WALEnd: 100}`: `(45,300,100)` is not behind; with `last.BehindSince` 10 minutes ago and `(45,300,50)`, behind since those 10 minutes.
- [ ] **Step 3: Run** `go test ./internal/controller -run TestReadPositions`; it fails to compile. Implement `readpositions.go`; both pass.
- [ ] **Step 4: Extend the slot's test** in `internal/cdc/postgres_test.go`: on a new slot, `Confirmed > 0`, and after writing `wal_filler`, `WALEnd-Confirmed >= 1_000_000`. Extend the query until `hack/postgres-test.sh` passes.
- [ ] **Step 5: Write the controller's tests**, with `fakeSlots`:
  - `TestASourceThatStopsReadingSaysSinceWhen`: over checks at 0, 15, 30 and 35 s, `status.slot.behindSince` is nil, then the first check's time, and the metric is 0, then 35.
  - `TestAnUnconfirmedPositionIsReadAgainSoon`: the reconcile at 30 s returns `RequeueAfter` 5 s, and the one at 35 s reads the slot again, then returns 15 s.
  - `TestSchemasAreReadOnceAMinute`: four checks 15 s apart read the registry once.
  - `TestSourcesOfUnreachableDatabasesDoNotHoldUpOthers`: the controller's options allow 16 reconciles at once.
- [ ] **Step 6: Implement.** `readSlot` calls `observe`; `slotDue` is also true `recheckAfter` after a reading that asked for a recheck; `SlotInterval` is 15 s in `cmd/provisioner`; `MaxConcurrentReconciles` goes from 4 to 16, as each unreachable database holds one for up to 10 s; `forgetSourceMetrics` and the finalizer forget the source. Run `just generate`, then `go test -race ./internal/controller ./internal/cdc`; it passes.
- [ ] **Step 7: Describe the metric and commit:** `Tell within a minute when a Postgres source stops reading (CHA-122)`.

### Task 3: The agent's lag, sooner and counted

**Files:**
- Modify: `cmd/agent/main.go`, `internal/agent/lag.go`, `internal/agent/markers.go`, `deploy/base/victoria-metrics/scrape.yaml`, `hack/lag-test.sh` (its allowance for the interval), `docs/metrics-labels.md`
- Test: `internal/agent/lag_test.go`, `internal/agent/markers_test.go`

**Interfaces:**
- Produces:
  - flag `-lag-interval`, 15 s by default; `-interval` stays 30 s for everything else
  - `Markers` with one method in place of `OnlyMarkers`: `Messages(ctx context.Context, topic string, partition int32, from, end int64) (int64, error)`, the messages a read_committed consumer still reads between the offsets; 0 means markers only
  - metric `changeport_consumergroup_lag_measured_timestamp_seconds{consumer_group,topic}`, from `lagValue.measuredAt`

- [ ] **Step 1: Turn `TestKafkaMarkers` into counts** on the same partition: `{3,6}` is 0, `{1,2}` is 0, `{2,6}` is 1, `{0,6}` is 2. Offsets the batches don't reach count as messages, so `TestOnlyMarkersOfNoBatches` wants `end - from`.
- [ ] **Step 2: Implement `Messages`** from the header's record count (int32 at byte 57), at most `last - from + 1` for a batch that begins before `from`; `go test ./internal/agent -run Markers` passes.
- [ ] **Step 3: Write `TestLagCollectorCountsMessagesNotMarkers`:** a group 4 offsets short, whose `Messages` is 2, reports `lag_messages` 2; one 180 short reports 180 and asks for no count.
- [ ] **Step 4: Write `TestLagCollectorSaysWhenItMeasured`:** after a good measurement at `testNow`, one 30 s later with `anchorErr` set for a group that moved keeps the measured time at `testNow`; a good one moves it.
- [ ] **Step 5: Implement both.** `read` returns the counts by group, topic and partition next to the offsets, and `lagOf` and `carried` use them where present. `go test -race ./internal/agent` passes.
- [ ] **Step 6: Set `scrape_interval: 15s`** on the `kafka-agent` and `changeport-sink` jobs, run `just platform-check` and `hack/lag-test.sh`, and update the measuring interval and sample budget in `docs/metrics-labels.md`.
- [ ] **Step 7: Commit:** `Measure lag every 15 seconds, in messages rather than offsets (CHA-122)`.

### Task 4: What the sink says of its schedule

**Files:**
- Modify: `internal/sink/metrics.go`, `internal/sink/engine.go`, `docs/metrics-labels.md`
- Test: `internal/sink/supervisor_test.go`, `internal/sink/engine_test.go`

**Interfaces:**
- Produces:
  - metric `changeport_sink_next_catch_up_timestamp_seconds{destination}`, set after each full catch-up to `next`; in the past while one runs
  - metric `changeport_sink_table_topic{destination,table,topic}`, 1 for each table landed
  - `func (m *Metrics) keep(d Destination)` in place of `keep(destination string, tables []DestinationTable)`; the topic is `d.topic(t)`
  - `func (m *Metrics) due(destination string, next time.Time)`

- [ ] **Step 1: Extend `TestAStoppedDestinationsMetricsGo`:** after `due`, both destinations have a next catch-up; `forget("warehouse")` leaves only lake's; a table no longer landed loses its topic series; 12 families remain.
- [ ] **Step 2: Implement both metrics** and call `due` where `Run` sets `next`; `go test ./internal/sink -run Metrics` passes.
- [ ] **Step 3: Write `TestCommitPositionTriesAgain`** for `commitPosition(ctx context.Context, commit func(context.Context) error, wait time.Duration) error`: a commit failing twice is called 3 times and returns nil; one that always fails is called 3 times and returns its error; a cancelled context stops it.
- [ ] **Step 4: Implement it,** and have `copyPosition` use it with a wait of 1 second; a last failure is still only logged. `go test -race ./internal/sink` passes.
- [ ] **Step 5: Commit:** `Say when each destination next catches up (CHA-122)`.

### Task 5: The rule

**Files:**
- Create: `internal/delivery/delivery.go`, `internal/delivery/delivery_test.go`

**Interfaces:**
- Produces:

```go
package delivery

type State string

const (
	Late         State = "Late"
	Starting     State = "Starting"
	SourceBehind State = "SourceBehind"
	Unknown      State = "Unknown"
	Waiting      State = "Waiting"
	UpToDate     State = "UpToDate"
)

// Fresh is how old a measurement may be to be believed.
const Fresh = 45 * time.Second

type Lag struct {
	Messages   int64
	MeasuredAt time.Time
}

// Source is a Postgres source's slot, as last read; both are zero when it
// never was.
type Source struct{ CheckedAt, BehindSince time.Time }

type Table struct {
	Now                      time.Time
	Pace, Threshold          time.Duration
	CaughtUpAt, LandingSince time.Time // zero when unknown
	Lag                      *Lag      // nil when not measured
	Source                   *Source   // nil for a custom source
}

func Judge(t Table) State
```

- [ ] **Step 1: Write `TestJudge`.** The base case is a pace of 15 minutes, a threshold of 30, caught up 5 minutes ago, a lag of 0 measured 10 s ago and a slot read 10 s ago. Each case changes only what it names:

| Case | Want |
| --- | --- |
| base | UpToDate |
| 240 messages wait | Waiting |
| 240 wait, caught up 45 minutes ago | Waiting |
| 240 wait, caught up 46 minutes ago | Late |
| caught up 3 days ago, nothing waits | UpToDate |
| caught up 46 minutes ago, no lag | Late |
| caught up 46 minutes ago, a lag of 0 measured 46 s ago | Late |
| no lag | Unknown |
| a lag of 0 measured 46 s ago | Unknown |
| slot read 46 s ago | Unknown |
| slot never read | Unknown |
| source behind, nothing waits | SourceBehind |
| source behind, 240 wait, caught up 46 minutes ago | Late |
| never caught up, landing for 5 minutes | Starting |
| never caught up, landing for 46 minutes, no lag | Late |
| custom source, nothing waits | UpToDate |

- [ ] **Step 2: Implement `Judge`** in the order of the spec's table; `go test ./internal/delivery` passes. Commit: `Decide in one place whether a table has everything (CHA-122)`.

### Task 6: The console's API and map

**Files:**
- Create: `internal/console/delivery.go`, `internal/console/delivery_test.go`
- Modify: `api/openapi.yaml`, `internal/metrics/metrics.go`, `internal/console/destination_handlers.go`, `internal/console/topology.go`, `internal/console/source_handlers.go:1082`, `internal/console/server_test.go`
- Test: `internal/metrics/metrics_test.go`, `internal/console/destination_handlers_test.go`, `internal/console/topology_test.go`

**Interfaces:**
- Consumes: `delivery.Judge`; `SlotStatus.BehindSince`; the metrics of Tasks 3 and 4
- Produces:
  - queries `LagMeasured` (per group), `SinkNextCatchUp` and `SinkFailingSince` (per sink table)
  - schema `TableDelivery`: `state` (required, the six states), `waiting` int64, `oldestSeconds` number, `oldestCapped` boolean, `caughtUpAt`, `landingSince`, `nextCatchUpAt`, `failingSince`, `sourceBehindSince` date-times
  - `DestinationTableStatus.delivery` in place of `caughtUpAt`; `TopologyWarehouseTable.delivery` in place of `behind` and `behindSeconds`; both absent for paused destinations, ones being deleted, and refused or stopped tables
  - `SlotHealth.behindSince`
  - `TopologyPipeline.sourceBehind` is true while `behindSince` is set, and `sourceBehindSeconds` then counts from it; otherwise the seconds stay Debezium's

```go
type deliveryInputs struct {
	values     map[metrics.Query][]metrics.Series
	thresholds v1alpha1.AlertSettingsSpec
	now        time.Time
}

func (s *Server) deliveryInputs(ctx context.Context, customerID string) deliveryInputs
func (in deliveryInputs) table(destination *v1alpha1.SnowflakeDestination, source *v1alpha1.PostgresSource, table cdc.Table) *api.TableDelivery
```

- [ ] **Step 1: Write `TestATablesDelivery`** on `table`, with the lag of group `changeport.sink.warehouse` on `cdc.SourceTopic("app", public.orders)`: all fields for a Waiting table; nil when paused, being deleted, refused and stopped; Unknown without any series; a custom source's topic judged without a slot; and nothing older than the destination's creation used for `caughtUpAt` or `landingSince`.
- [ ] **Step 2: Add the queries and the schema,** `just generate`, and implement `delivery.go`. A store that can't answer is logged and gives no values, so tables read Unknown and the page still loads. The test passes.
- [ ] **Step 3: Replace `caughtUp` in `destinationView`, and `sinkTimes` in the pipelines,** by `deliveryInputs`. Update `TestADestinationSaysHowFarEachTableIs` (orders Waiting, customers without a delivery as it stopped) and `TestPipelinesFollowTablesIntoTheWarehouse` (the same cases, plus a source with `behindSince` 4 minutes ago). `go test -race ./internal/console ./internal/metrics` passes.
- [ ] **Step 4: Commit:** `Serve each table's delivery state to the console (CHA-122)`.

### Task 7: The page, the list and the map

Load `frontend-craft` first, and `design-review` and `qa` before handing off.

**Files:**
- Create: `web/src/lib/delivery.ts`, `web/src/lib/delivery.test.ts`
- Modify: `web/src/pages/destinations/{progress.ts,DestinationPage.tsx,Destinations.tsx,destinations.test.tsx}`, `web/src/lib/{pipelines.ts,pipelines.test.ts,topology.test.ts}`, `web/src/pages/sources/SourcePage.tsx`

**Interfaces:**
- Consumes: `TableDelivery` of Task 6
- Produces: `deliveryText(d: TableDelivery, unit: "change" | "message", now: number): { text: string; detail?: string; tone: Tone }`, `worstDelivery(d: Destination): TableDelivery | undefined`

- [ ] **Step 1: Write the tests of `deliveryText`:**

| Delivery | Text | Detail | Tone |
| --- | --- | --- | --- |
| UpToDate | Up to date | | ok |
| Waiting, 240, 240 s, next in 6 minutes | About 240 changes waiting, oldest 4 minutes | Next catch-up in 6 minutes | ok |
| Waiting, 1, next in the past | 1 change waiting, oldest 4 minutes | Catching up now | ok |
| Waiting, capped | About 240 changes waiting, oldest over 23 hours | | ok |
| Late, 1900, caught up 52 minutes ago | Late: about 1,900 changes waiting | Last caught up 52 minutes ago | behind |
| Late, never caught up, landing for 2 hours | Late: not caught up yet | Landing since 2 hours ago | behind |
| Late, no count | Late | Last caught up 52 minutes ago | behind |
| SourceBehind since 10:42 today | Can't confirm: the source hasn't read its database since 10:42 | | behind |
| Unknown | Can't tell right now: a measurement is missing | | idle |
| Starting | Not caught up yet | | idle |

  A `failingSince` 12 minutes ago puts "Catch-ups have failed for 12 minutes; the next one tries again" in the detail of any state. A custom source's unit is "message". A time of another day carries its date.
- [ ] **Step 2: Write the test of `worstDelivery`:** Late, SourceBehind, Unknown, Waiting, Starting, UpToDate, worst first, leaving out tables without a delivery.
- [ ] **Step 3: Implement both,** and remove `behind`, `furthestBehind` and `formatBehind`. The row's stat and the list's column are "Status", "–" without a delivery; both cards' descriptions explain it. `warehouseHop` uses the text in lower case; `sourceHop` says "not reading for 4 minutes" while the source is behind.
- [ ] **Step 4: Add to the source page's slot card** the row "Not reading since", shown only while `behindSince` is set.
- [ ] **Step 5: Run** `just web-check`, then check the page, the list and the map at 1280 and 375 pixels, in light and dark, with every state. Commit: `Show whether each warehouse table has everything (CHA-122)`.

### Task 8: The alerts

**Files:**
- Modify: `deploy/base/alerting/rules/snowflake-destinations.yaml`, `deploy/base/alerting/rules/postgres-sources.yaml`, `hack/cdc-alerts-test.sh`, `docs/alerts.md`, `site/content/docs/alerts.md`
- Test: `internal/alerts/snowflake_test.go`, `internal/alerts/sources_test.go`

**Interfaces:**
- Consumes: the metrics of Tasks 2, 3 and 4

Both `SnowflakeTableBehind` and `SnowflakeDestinationFarBehind` leave out, inside their outer `max by`, the tables known to have nothing waiting:

```
unless on (tenant, destination, table) (
  max by (tenant, destination, table, topic) (changeport_sink_table_topic)
  and on (tenant, destination, topic) label_replace(
    max by (tenant, consumer_group, topic) (changeport_consumergroup_lag_messages{consumer_group=~"changeport[.]sink[.].+"}) == 0
    and on (tenant, consumer_group, topic)
    time() - max by (tenant, consumer_group, topic) (changeport_consumergroup_lag_measured_timestamp_seconds) < 300,
    "destination", "$1", "consumer_group", "changeport[.]sink[.](.+)"
  )
)
```

`PostgresSourceBehind` becomes `changeport_source_behind_seconds and on (tenant, source) (changeport_source_phase{phase=~"Snapshotting|Streaming"} == 1)`, compared with the same threshold.

- [ ] **Step 1: Stage three more tables** in `TestSnowflakeRulesAgainstVictoriaMetrics`, each caught up 5 hours ago at a pace of 15 minutes: `quiet` with a lag of 0 is not named; `busy` with 40 waiting is; `blind` with a lag of 0 measured 10 minutes ago is. The tables staged today have no lag and still fire.
- [ ] **Step 2: Write `TestSourceBehindRuleAgainstVictoriaMetrics`** with a threshold of 900: 1200 while Streaming fires, 0 and 600 don't, and 1200 while Stopped doesn't.
- [ ] **Step 3: Change the rules;** `hack/usage-test.sh`, which runs both tests against VictoriaMetrics, passes, and so does `go test ./internal/alerts`.
- [ ] **Step 4: In `hack/cdc-alerts-test.sh`,** once REPLICATION is gone and a row changed, `status.slot.behindSince` must be set within 45 seconds, and gone within 60 of getting REPLICATION back. Add `PostgresSourceBehind` to the alerts expected there, as the test's threshold is 120 s. `just e2e alerts` passes.
- [ ] **Step 5: Update both alert guides and commit:** `Alert on tables with changes waiting, and on sources that stop reading (CHA-122)`.

### Task 9: Measured end to end, and written down

**Files:**
- Modify: `web/e2e/clerk/destinations.spec.ts`, `docs/{snowflake,cdc,console,runbook}.md`, `docs/PROJECT_PLAN.md`, `site/content/docs/snowflake.md`
- Test: the browser test itself

- [ ] **Step 1: Extend the browser test** of a destination at its 15-minute pace, asserting on the page and logging the seconds each took:
  - the tables read "Up to date" once landed;
  - an inserted order shows "waiting" on orders within 60 s, with a next catch-up;
  - customers, unchanged, stays "Up to date";
  - with the source's role `NOREPLICATION` and its connection ended, a changed row shows "Can't confirm" within 60 s, and that is gone within 90 s of getting it back;
  - the pipeline's text on the overview matches the new words.
- [ ] **Step 2: Run it** against kind and the Snowflake test account, three times. Put the measured times in `docs/snowflake.md`, in place of the calculated ones if they differ.
- [ ] **Step 3: Update the docs:** the state table and what each needs in `docs/snowflake.md`; `behindSince` in `docs/cdc.md` and the runbook's "A Postgres source falls behind" and "A Postgres source stalls"; the page and the map in `docs/console.md`; "How often tables catch up" for customers; in the project plan the decision, CHA-141 and CHA-142, and the range of issues on Phase 9.
- [ ] **Step 4: Run every check:** `just lint test`, `just web-check`, `just site-check`, `just check-text`, `just shellcheck`, `hack/ci-changes-test.sh`, and `just e2e` for `cdc`, `sources`, `destinations` and `alerts`.
- [ ] **Step 5: Have a `fresh-eyes-reviewer` review the branch,** fix what it confirms, and commit: `Document how the console tells a table is behind (CHA-122)`.
