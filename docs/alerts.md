# Alerts about customers' applications

Changeport watches how customers' applications use their clusters and tells
them when something looks wrong: a consumer group that falls behind or
stops, clients that are throttled, requests that fail, Postgres sources
that hold back their database, and Snowflake destinations whose tables fall
behind or stop. Alerts show in the console as they fire and clear, and go
to the customer's own Slack, PagerDuty or webhook. Admins choose the
thresholds of the alerts about their applications, their Postgres sources
and their Snowflake destinations.

What each alert means for the customer, and what to do about it, is in the
customer docs: [site/content/docs/alerts.md](../site/content/docs/alerts.md),
published at `/docs/alerts.html` on the site. Each customer alert's `docs`
annotation names its section there, relative to the docs' address, which
`internal/alerts`'s tests check; the console links it from the alert, and
customers' Slack messages and PagerDuty incidents link it too
(`CHANGEPORT_DOCS_URL`, below).

Changeport's operators are paged about the cluster itself, such as a broker
that is down, and act on it; see [runbook.md](runbook.md).

| Alert | Fires when | Default |
| --- | --- | --- |
| `ConsumerGroupLagHigh` | A consumer group's oldest unconsumed message on a topic is older than the threshold, for a minute | 10 minutes |
| `ConsumerGroupStuck` | A consumer group has not committed on a topic for longer than the threshold, while messages wait for it and keep arriving | 15 minutes |
| `ClientThrottled` | A client is throttled for longer than the threshold at a time, for 5 minutes | 100 ms |
| `TopicRequestErrors` | More than the threshold of a topic's produce and fetch requests fail, for 5 minutes | 5% |
| `ClientRecordErrors` | A producer fails to send more than the threshold of its records, for 5 minutes | 5% |
| `PostgresSourceBehind` | A running Postgres source has not read everything its database wrote for longer than the threshold, for 5 minutes | 15 minutes |
| `PostgresSourceRetainedWALHigh` | A source's slot keeps more WAL than the threshold in a database without `max_slot_wal_keep_size`, for 30 minutes | 20 GB |
| `PostgresSourceSlotFilling` | A source's slot keeps more than the threshold's share of what the database's `max_slot_wal_keep_size` allows, for 10 minutes | 50% |
| `PostgresSourceSchemaChangeBreaking` | Tables of a Postgres source changed in a way that breaks consumers of their topics, until an admin acknowledges the changes; only on or off | On |
| `PostgresSourceNumbersLeftOut` | Columns of a Postgres source had a `NaN` or an infinity in a `numeric` in the last day, which arrives as null, or leaves its row out if the column is in the key; only on or off | On |
| `CustomSourceSchemaChangeBreaking` | The schema of a topic custom sources write changed in a way the registry allows and that still breaks its consumers, until an admin acknowledges it; one per topic, and on or off with the alert above | On |
| `SnowflakeTableBehind` | A table of a Snowflake destination has not caught up with its source for longer than the destination's pace plus the threshold, and is not known to have nothing waiting, for 5 minutes | 30 minutes |
| `SnowflakeStreamBehind` | A streaming destination has a table whose oldest waiting change is older than the threshold, or that has not caught up for that long and is not known to have nothing waiting (`reason="destination"`); or its Postgres source has not read its database for that long (`reason="source"`); for 30 seconds | 1 minute |
| `SnowflakeTableStopped` | Tables of a destination are stopped, for 5 minutes; only on or off | On |
| `SnowflakeRowCountsDiffer` | Tables of a destination have fewer or more rows than in Postgres, counted twice; only on or off | On |

Each alert can be turned off. The errors threshold is shared by the two
error alerts, and the schema change alert's switch by the Postgres and
custom sources' alerts. Settings take effect within two minutes: the provisioner
exports them within seconds, VictoriaMetrics scrapes it every 15 seconds
and answers queries 30 seconds behind, and vmalert evaluates the rules
every 30 seconds. The Postgres sources' rules are in
`deploy/base/alerting/rules/postgres-sources.yaml`, with the alerts whose
thresholds are fixed:

- `PostgresSourceStalled` (for the customer) and
  `PostgresSourceConnectorStalled` (for operators): a running source has
  written no heartbeat for about 35 minutes (5 minutes without one, held
  for 30), while its slot keeps more and more WAL, and only while its
  customer's brokers are scraped, as without their metrics every source
  would look stalled. Its connector stopped reading without failing, as when it cannot
  open its replication connection and retries without end: Connect calls
  it running, its phase stays Streaming, and Debezium's own metrics go with
  its task. `PostgresSourceBehind` fires first, unless the customer turned it
  off or allows more, as it reads the slot's confirmed position
  (`changeport_source_behind_seconds`). A source writes its
  heartbeat to `changeport.cdc.heartbeat.<source>` every 10 seconds, which the
  brokers' per-topic metrics count; Connect's count of written records does
  not tell, as each retry writes a notification.
- `PostgresSourceConnectorBehind` (for operators): a source more than an
  hour behind, whatever the customer allows, before its slot nears the
  limit, where `PostgresSourceSlotNearLimit` pages at 80%.

The Snowflake destinations' rules are in
`deploy/base/alerting/rules/snowflake-destinations.yaml`. Each alert is about
a destination rather than each of its tables, as what holds one table up,
such as the destination's key or warehouse, often holds up all of them, and
the destination's page in the console shows each table. How far behind a
table is comes from when its sink last saw it catch up
(`changeport_sink_caught_up_timestamp_seconds`), the latest of the last three
days, so that a sink that restarted, which has none until its first
catch-up, does not hide it, and without one, from when the sink began
landing the table (`changeport_sink_landing_since_timestamp_seconds`), as for
a table whose first catch-up has yet to end; only the tables the destination
lands and that are not stopped count. A restarted sink starts each table as
stopped or not as its status has it, so that a stopped table's alert does
not resolve and fire again. A table catches up once each pace, so the behind
threshold is on top of the pace. The stopped alert has no threshold, as no
rule can wait a time a setting gives; it fires after 5 minutes. The
operators' alerts, with fixed thresholds:

- `SnowflakeDestinationFarBehind`: a table two hours later than its pace.
- `SnowflakeSinkFailing`: a table's catch-ups failing on errors the sink
  tries again, of Snowflake, Kafka, the registry or the network, for longer
  than the destination's pace and 30 minutes
  (`changeport_sink_failing_since_timestamp_seconds`). The sink tries a
  failed catch-up three times at once, then at the next pace, so a count of
  failures over a fixed window would miss a destination at a slow pace.
- `SnowflakeSinkRestarting`: the sink restarted three times or more in an
  hour, from its process's start time.
- `SnowflakeSinkDown`: the provisioner says the sink should land a
  destination (`changeport_destination_lands`), and no pod of it has been
  scraped for 15 minutes.
- `SnowflakeRowsLostOrExtra`: the same as the customer's
  `SnowflakeRowCountsDiffer`, which the customer cannot turn off. It pages,
  as rows that differ are most likely our fault
  ([snowflake.md](snowflake.md#row-counts)).

The two alerts on row counts are in one group, over one metric the
provisioner exports (`changeport_destination_row_difference`), and wait for
nothing, as the sink has counted twice by then: the customer and we are told
at the same time. Their texts name how many rows differ and ask
VictoriaMetrics in how many tables. `hack/alerting-tests` checks when they
fire and what they say, with vmalert's own test runner (`just
alerting-check`).

A streaming destination has no pace, and its tables follow their source
within moments, so `SnowflakeStreamBehind` has a file and a group of its own,
`snowflake-streaming.yaml`, which vmalert evaluates every 15 seconds.
`SnowflakeTableBehind` leaves out the tables of streaming destinations that
caught up once, and still covers one that never did.

- **Which tables:** those the provisioner says should follow their source
  (`changeport_destination_table_streaming`), so the alert is silent for a
  paused destination, a stopped table, a first copy and a resync, and fires
  while the sink is down.
- **Its source:** the time since the slot was last read counts too, as a
  database that cannot be reached leaves `changeport_source_behind_seconds`
  at its last value. A paused source does not count; a failed one does.
- **How soon:** at most 2 minutes 45 seconds after the commit of the change
  that waits, by calculation: the threshold of 60, 30 to measure and scrape,
  30 of VictoriaMetrics' delay, 15 to the next evaluation, and holding for
  30, so that a sink that restarts stays silent. Alertmanager sends it up to
  30 seconds later.

`internal/alerts`' `TestSnowflakeRulesAgainstVictoriaMetrics` and
`TestStreamBehindRuleAgainstVictoriaMetrics` run these
rules on series imported into a VictoriaMetrics, in situations hard to stage
on kind: tables days behind, a sink that restarted, or one that keeps
restarting; `hack/usage-test.sh` runs it on kind.

## How it works

For operators:

- **Thresholds:** a customer's settings are its `AlertSettings`, named
  `alerts`, in its namespace; without them the defaults apply
  (`v1alpha1.DefaultAlertSettings`, which the CRD's defaults match). The
  provisioner exports each customer's thresholds as
  `changeport_alert_threshold{tenant, alert}`, and the rules in
  `deploy/base/alerting/rules/customers.yaml`, `postgres-sources.yaml`,
  `custom-sources.yaml`, `snowflake-destinations.yaml` and
  `snowflake-streaming.yaml` compare with them, so one set of rules serves
  every customer. An alert that is off has no threshold, and one only on or
  off has 1.
- **Receivers:** the console writes each receiver's secret once into a
  Secret of type `changeport.io/alert-receiver` in the customer's namespace,
  which the console's admission policy allows it and nothing else, and
  names the Secret in the settings. Only the provisioner reads it.
- **Links to the docs:** the console and the provisioner read the docs'
  address from `CHANGEPORT_DOCS_URL`. The console passes each alert's `docs`
  annotation on, and the web app joins the two. The provisioner puts the
  address into customers' Slack messages ("What to do") and PagerDuty
  incidents (a link), and refuses an address a template would read as its
  own. Webhooks get the annotation as it is. Without the address, nothing
  links the docs.
- **Routing:** the provisioner writes Alertmanager's configuration, the
  Secret `alertmanager-generated` in `metrics`, from the base configuration
  (the ConfigMap `alertmanager-config`, with the operators' routes) and a
  route per customer with receivers. A customer's route matches only alerts
  for customers (`audience="customer"`) with its own `tenant`, so one
  customer's alerts never reach another's receivers; customers' alerts never
  reach the operators' Slack either. Alertmanager reloads the configuration
  within a minute of a change.
- **Alertmanager** may reach only DNS and the internet (its NetworkPolicy),
  so a customer's webhook cannot point it into the platform; the console
  also refuses webhooks that resolve to private addresses, and plain HTTP.
  On kind, the console's `-allow-private-receivers` lets the test webhook
  in, and the kind overlay lets Alertmanager reach it.
- **The console** reads the customer's active alerts from Alertmanager,
  always for the signed-in customer's tenant, and streams them to the
  browser as server-sent events (`GET /api/customer/alerts/stream`): the
  list at once, then again whenever it changes. A stream ends when the
  session token expires, and the browser opens a new one with a fresh
  token.
- `web/e2e/clerk/alerts.spec.ts` stops a consumer group on kind, and waits
  for its alert in the console and at a webhook, then for both to clear.
