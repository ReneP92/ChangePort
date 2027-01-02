# Metrics labels

Every metric Changeport stores carries the labels below, from the first
customer on, so that observability, alerting and usage metering can slice by
customer, and so that shared clusters in Phase 6 add tenants without
relabeling anything. The store is VictoriaMetrics single-node
(`deploy/base/victoria-metrics`), which scrapes the brokers itself.

## Labels

| Label | Meaning | Source |
| --- | --- | --- |
| `tenant` | The customer ID, such as `acme` or `c-7f3k2q` | Pod label `changeport.io/tenant`, which the provisioner puts on the Kafka resource and Strimzi copies to the pods |
| `cluster` | The Kafka cluster (the Strimzi `Kafka` resource) | Pod label `strimzi.io/cluster` |
| `env` | The environment: `kind`, `dev` or `prod` | The overlay sets it on the metrics store (`CHANGEPORT_ENV`) |
| `node_id` | The Kafka node ID of the broker or controller | The number at the end of the pod name |
| `zone` | The availability zone of the broker | Pod label `topology.kubernetes.io/zone` |
| `instance` | The pod, by name rather than address, so that restarts keep it | The pod name |
| `topic` | The topic, on per-topic metrics | The Strimzi Metrics Reporter |
| `partition` | The partition, only on per-partition metrics (log size) | The Strimzi Metrics Reporter |
| `listener`, `request`, `networkProcessor` | The broker listener, API request type and network thread | The Strimzi Metrics Reporter |

On dedicated clusters `cluster` and `tenant` hold the same ID. They are
separate labels because a shared cluster in Phase 6 serves many tenants:
there `cluster` names the shared cluster, and the tenant of each series comes
from its topic prefix or principal.

Client telemetry (KIP-714, below) adds the labels of the client a series
comes from, next to `tenant`, `cluster` and `env`:

| Label | Meaning | Source |
| --- | --- | --- |
| `principal` | The Kafka user a client connects as, such as `User:admin` | The broker, as the Kafka agent configures the reporter |
| `client_id` | The `client.id` an application sets | The broker, as the Kafka agent configures the reporter |
| `client_instance_id` | The KIP-714 ID of one client instance, new on every start | The reporter, always |
| `topic`, `partition` | The topic and partition, on a client's per-topic metrics | The client's own attributes |
| `consumer_group` | The consumer group, on the agent's lag metrics | The Kafka agent |

The client library and version (`client_software_name` and
`client_software_version`) are part of KIP-714 but not among the labels the
reporter can add.

No label may take unbounded values: never message keys, offsets, client IP
addresses or timestamps.

The Kafka agent next to each cluster exports its own metrics
(`changeport_agent_*`) with `tenant`, `cluster` and `instance`, and each
consumer group's lag with `consumer_group` and `topic` added:

| Metric | Meaning |
| --- | --- |
| `changeport_consumergroup_lag_seconds` | Age of the oldest message the group has not consumed yet, the highest over the topic's partitions |
| `changeport_consumergroup_lag_messages` | Messages the group has not consumed yet, summed over the topic's partitions |
| `changeport_consumergroup_lag_capped` | 1 when the lag is older than 23 hours, so `lag_seconds` is a lower bound |
| `changeport_consumergroup_lag_measured_timestamp_seconds` | When the agent last measured the group's lag on the topic, which stops moving while it cannot look up every partition |
| `changeport_consumergroup_committed_timestamp_seconds` | When the group's committed offsets on the topic last moved, as far as the agent saw since it started |
| `changeport_consumergroup_committed_offsets` | The group's committed offsets on the topic, summed over its partitions; their rate is how many messages a second the group consumes, whether or not its clients send telemetry |
| `changeport_consumergroup_partitions_behind_log_start` | Partitions of the topic whose committed offset is below the log's start: retention deleted messages the group never read ([diagnosis.md](diagnosis.md)) |
| `changeport_agent_last_success_timestamp_seconds` | When the agent last reconciled the cluster's topic settings |
| `changeport_events_written_total` | Changes the agent recorded for the timeline ([timeline.md](timeline.md)); the provisioner exports its own |
| `changeport_events_write_failures_total` | Failed writes to the timeline's store, which are retried |
| `changeport_events_dropped_total` | Changes dropped because too many waited for the store |

The agent measures lag every 15 seconds without reading a message's
contents. It reads each group's committed offsets and the partitions' end
offsets, looks
up the offsets at fixed times in Kafka's time index (15 seconds to 23 hours
ago), and interpolates the age of the oldest unconsumed message between the
two times around it. The estimate is exact under steady traffic and off by
at most the gap between those two times otherwise: 15 seconds below a
minute, half an hour around an hour and a half. It depends on producers'
clocks, since it uses the time the producer gave each message. Classic and
KIP-848 consumer groups are both covered; groups that keep their offsets
outside Kafka are not. When a lookup fails, for example while a topic
switches to tiered storage, a group that consumed nothing since the last
measurement still waits on the same message, so its lag carries forward
older by the time since, and its messages behind are counted again; a group
that did consume keeps its last value instead of reporting a wrong one.

A transaction ends with a marker that takes an offset but is no message,
and consumers that commit the offset after their last message, as
librdkafka-based clients and franz-go do, stop short of a partition's end
by it. On a topic written in transactions, such as a Postgres source's,
such a group would seem a message behind, ever older, and page as
`ConsumerGroupLagHigh` while its table is idle. So when a group is at most
16 offsets short of a partition's end, the agent fetches those offsets,
with `read_committed`, and counts the messages from the record batches'
headers: transaction markers, and batches of aborted transactions, which
`read_committed` consumers never see, are no lag. It keeps nothing of what
it fetched, and when the fetch fails it reports the offsets as lag. Farther
behind, `lag_messages` counts offsets, markers included.

## Health

The console exports the health level of each customer's topics and consumer
groups ([diagnosis.md](diagnosis.md#health)), with `tenant` and either
`topic` or `consumer_group`; the `changeport-console` job copies `tenant`
into `cluster`, and keeps nothing else of the console's.

| Metric | Meaning |
| --- | --- |
| `changeport_health_level` | 1 for a topic or group that needs attention, 2 at risk; healthy ones have no series |
| `changeport_health_checked` | 1 for each customer the console diagnosed in its last look, every minute |

A healthy cluster adds one series; each topic or group that is not healthy
one more, while it is not.

## Customers, certificates and volumes

The provisioning controller, in the provisioner, exports each customer's
cluster as it sees it, with `tenant`; the `changeport-provisioner` job copies
`tenant` into `cluster`. A customer being deprovisioned has none of these
series, so it raises no alerts:

| Metric | Meaning |
| --- | --- |
| `changeport_customer_ready` | 1 while the `Customer` is Ready |
| `changeport_customer_brokers` | The brokers the cluster runs, as its profile (`profile`) says |
| `changeport_customer_provisioned_timestamp_seconds` | When the cluster first became Ready; absent before, so that alerts about a cluster that is down wait for it |
| `changeport_customer_trial_ends_timestamp_seconds` | When the customer's trial ends; absent for a customer not on a trial |
| `changeport_alert_threshold` | The threshold of each of the customer's alerts about its own applications and Postgres sources (`alert`), from its alert settings or the defaults ([alerts.md](alerts.md)); absent while the alert is off |

Two jobs read what Kubernetes components know about customers, each series
with the `tenant` (and `cluster`) of its `namespace`, `customer-<tenant>`:

- `cert-manager` scrapes cert-manager's controller:
  `certmanager_certificate_expiration_timestamp_seconds` and
  `certmanager_certificate_ready_status`, by certificate (`name`).
- `kubelet` scrapes every node's kubelet through the API server:
  `kubelet_volume_stats_used_bytes`, `kubelet_volume_stats_capacity_bytes`
  and `kubelet_volume_stats_available_bytes`, by claim
  (`persistentvolumeclaim`), only for customers' namespaces. Volumes that
  report no usage, such as kind's host paths, have none.

## Postgres CDC sources

A customer's Postgres sources (docs/cdc.md) have series from two places,
each with `tenant`, `cluster`, `env` and `source`, the source's name. The
alerting rules in `deploy/base/alerting/rules` watch them.

The source controller, in the provisioner, reads each source's replication
slot in the customer's database every 15 seconds and exports what it found, and
counts the schema changes its tables keep; the
`changeport-provisioner` job keeps the series' own `tenant` and `source`
labels, and copies `tenant` into `cluster`:

| Metric | Meaning |
| --- | --- |
| `changeport_source_retained_wal_bytes` | WAL the slot keeps in the database, which grows while the source is paused, failed or behind |
| `changeport_source_slot_safe_wal_bytes` | How much more WAL the slot may keep before the database invalidates it; absent without `max_slot_wal_keep_size` |
| `changeport_source_slot_lost` | 1 once the database has invalidated the slot (`wal_status` lost) |
| `changeport_source_slot_checked_timestamp_seconds` | When the controller last read the slot; it stops moving while the database cannot be reached |
| `changeport_source_behind_seconds` | How long ago, at that reading, the source had last read everything in its database ([cdc.md](cdc.md#keeping-the-customers-database-safe)); 0 while it confirms within 20 seconds what the database held |
| `changeport_source_phase` | 1 for the source's phase (`Pending`, `Snapshotting`, `Streaming`, `Stopped`, `Failed` or `Deleting`), 0 for the others |
| `changeport_source_schema_changes_unacknowledged` | The schema changes a topic keeps that can hurt its consumers and no admin acknowledged, by `kind` and `severity` (`Caution`, `Breaking` or `Dangerous`); absent for none. For `kind="postgres"`, by `source` and `table`, for the tables of the source's spec, and absent for a source being deleted ([cdc.md](cdc.md#schema-changes)). For `kind="custom"`, by `topic`, without a source, as several can write one topic, and absent once none does ([custom-sources.md](custom-sources.md#schema-change-warnings)) |

The Kafka Connect worker of a customer with sources exports Debezium's and
Connect's metrics through its JMX exporter on port 9404, which the template
configures; the `kafka-connect` job scrapes it. Only these, besides the
JVM's own:

| Metric | Meaning |
| --- | --- |
| `debezium_streaming_millisecondsbehindsource` | How long ago the last change the source read happened in the database |
| `debezium_streaming_millisecondssincelastevent` | How long ago the source read its last change |
| `debezium_streaming_connected` | 1 while the source is connected to the database's replication stream |
| `debezium_streaming_totalnumberofeventsseen` | Changes the source has read since its connector started |
| `debezium_streaming_numberofcommittedtransactions` | Transactions the source has read since its connector started |
| `debezium_streaming_queueremainingcapacity`, `debezium_streaming_queuetotalcapacity` | How full the queue between reading and writing is |
| `kafka_connect_connector_status`, `kafka_connect_task_status` | 1 for the connector's and its task's state, in `status`: running, paused, stopped, failed or unassigned |
| `kafka_connect_source_record_poll_total`, `kafka_connect_source_record_write_total` | Records the task has read from Debezium and written to Kafka |
| `kafka_connect_task_record_errors_total`, `kafka_connect_task_record_failures_total` | Records the task could not handle |
| `changeport_source_unwritable_numeric_timestamp_seconds` | When the source last read a `NaN` or an infinity in a `numeric`, by `schema`, `table`, `column` and what was `lost`, the `value` or the `row` ([cdc.md](cdc.md#numbers-that-cannot-be-written)). Absent for a column without any since the worker started |

The transactions controller, in the provisioner, reads the transactions
open on the topics Kafka Connect writes every 30 seconds, for each customer
with sources, and ends those that hang
([cdc.md](cdc.md#hanging-transactions)). Its series have `tenant` alone,
which the `changeport-provisioner` job copies into `cluster`:

| Metric | Meaning |
| --- | --- |
| `changeport_transactions_hanging` | The hanging transactions it found and could not end, or leaves to an operator, at its last look |
| `changeport_transactions_ended_total` | The hanging transactions it ended |
| `changeport_transactions_checked_timestamp_seconds` | When it last read the transactions; it stops moving while the cluster does not answer |

## Custom sources

Each custom source's Kafka user, `source-<name>` (docs/custom-sources.md),
has a produce quota far above what its cluster can take, so it never
throttles. While any user has a quota, each broker reports the writes of
every user that writes to it, with `user` and `client_id` (empty) besides
the broker's labels:

| Metric | Meaning |
| --- | --- |
| `kafka_server_produce_byte_rate` | Bytes per second the user wrote to the broker over the quota's window, 41 seconds (`quota.window.num`), so that every write shows in a 30-second scrape; 0 once it stops |

That includes users without a quota: on kind, with two custom sources,
`admin` and `CN=changeport-registry` (URL-encoded) had a series too. A user's
series stays, at 0, after it stops writing or is deleted, until Kafka drops
its idle quota sensors (after an hour, Kafka's default). So a broker sends
one series per custom source, plus one for `admin` and each platform user
that writes (the registry's, Kafka Connect's): 50 sources on a three-broker
cluster add about 160. The brokers' throttle time per user stays out of the
allow list.

## Snowflake destinations

The Snowflake sink of a customer with destinations (docs/snowflake.md)
exports each destination's tables' series, with `tenant`, `cluster`, `env`,
`instance`, `destination`, the destination's name, and `table`, the source
table as `<schema>.<name>`, or a custom source's topic by its name; the
`changeport-sink` job scrapes them. A
destination's series go once its engine stops, as when it is stopped or
deleted, and a table's once the destination no longer lands it.

| Metric | Meaning |
| --- | --- |
| `changeport_sink_rows_merged_total` | Rows of the warehouse table the table's changes inserted, updated or marked deleted |
| `changeport_sink_batches_merged_total` | Batches of the table's changes merged, each in a transaction; a truncate, which merges no batch, does not count |
| `changeport_sink_bytes_merged_total` | Bytes of the change messages, keys and values as the topic holds them, in the batches merged; the console's usage shows them as delivered |
| `changeport_sink_batch_duration_seconds` | A histogram of how long each batch took to load into Snowflake and merge into the warehouse table |
| `changeport_sink_latest_change_timestamp_seconds` | When the latest change merged into the warehouse table committed in Postgres, or, for a custom source's topic, was written to it. Its age grows while nothing changes the table, so it tells how fresh the data is, not whether the sink keeps up |
| `changeport_sink_caught_up_timestamp_seconds` | When the table last caught up with everything its topic held; it moves every catch-up, at the destination's pace, while the sink keeps up, and stops while the table is stopped or failing |
| `changeport_sink_table_stopped` | 1 while the table is stopped, with why in the destination's status, else 0, for each table the destination lands from the start of its engine, as its status has it until a catch-up says otherwise; a refused table, which only resyncs, has none, so the alerts read it as the tables the destination lands |
| `changeport_sink_failures_total` | Failed catch-ups of the table, by `kind`: `transient`, of Snowflake, Kafka, the registry or the network, tried again; `authentication`, `account`, `privileges` or `warehouse_suspended`, which need the customer; `schema_change` or `change`, of a change that cannot land (`snowflake.Kind`) |
| `changeport_sink_failing_since_timestamp_seconds` | When the table's catch-ups began failing on errors the sink tries again, including those of the destination's catch-up before any table's, such as Kafka not answering; absent while they do not, and once the table catches up or stops |
| `changeport_sink_landing_since_timestamp_seconds` | When the sink began landing the table: its start, or when the destination added the table since; the alerts' stand-in for a table that has yet to catch up |
| `changeport_sink_table_topic` | 1 for each table the destination lands, with the `topic` its changes come from, which joins the sink's series with the agent's lag |
| `changeport_sink_interval_seconds` | How often the destination's tables catch up, its pace, by `destination` only; 0 while they stream |
| `changeport_sink_next_catch_up_timestamp_seconds` | When the destination's tables next catch up, by `destination` only; in the past while they catch up, and absent while they stream |
| `process_start_time_seconds` | When the sink's process started, from Go's process collector with the rest of `process_*` and `go_*`; a change, or a new pod's series, is a restart |

The provisioner exports `changeport_destination_lands`, by `tenant` and
`destination`, 1 while the sink should run a destination's engine (`SnowflakeDestination.Lands`:
it runs, has passed its checks, and is neither refused nor waiting for its
source), else 0; the operators' `SnowflakeSinkDown` compares it with the
sink's `up`. It also exports `changeport_destination_created_timestamp_seconds`,
by the same labels, when the destination was made: a table that last caught
up before then did so for an earlier destination of the name, which the
alerts on tables behind leave out.

For the streaming destinations that land, the provisioner exports two more,
which `SnowflakeStreamBehind` starts from, as the sink's own series go when
it does:

| Metric | Meaning |
| --- | --- |
| `changeport_destination_streaming` | 1 for each, by `tenant`, `destination` and `source`, its Postgres source, absent for a custom one |
| `changeport_destination_table_streaming` | 1 for each of its tables that should follow its source, by `tenant`, `destination`, `table` and `topic`; absent for one that is refused, stopped, being copied for the first time or resynced |

For a table whose rows differ from its Postgres source
([snowflake.md](snowflake.md#row-counts)), the provisioner exports
`changeport_destination_row_difference`, by `tenant`, `destination` and
`table`: by how many rows, missing in Snowflake or too many, always
positive. It comes from the last result in the destination's status, so it
stays while the destination is paused, the sink is down, or later checks give
no result. A table whose counts match, or differ by what a change of its
partitions explains, has none.

The sink's consumer group of each destination, `changeport.sink.<destination>`,
gets the agent's lag series like any group, as the sink copies each table's
position there.

## Client telemetry

Kafka clients push their own metrics to a broker (KIP-714): Java clients
from Kafka 3.7 on do by default, all of them, per topic too; librdkafka-based
clients from 2.5 on push only KIP-714's required ones, such as request
latency and throttle time, without a topic; franz-go pushes none. The
brokers run Strimzi's metrics reporter, which exposes what clients push as
`clients_*` series on the same port 9404, such as
`clients_org_apache_kafka_producer_record_send_total`. Customers do not
change their code or configuration.

The reporter labels each client's series with its client ID and Kafka user
(`prometheus.metrics.reporter.client.telemetry.labels`). Strimzi forbids
that option in the Kafka resource, so the Kafka agent sets it as a
cluster-wide dynamic broker config, which the reporter applies without a
restart; client addresses, which it could add too, are left out as
unbounded.

Clients push only what a client metrics subscription asks for. The Kafka
agent keeps the platform's, named `changeport`, in place: about 30 metrics,
by full name, in `internal/agent/telemetry.go`, pushed every minute
(every 5 seconds on kind, for the tests). They are KIP-714's standard
metrics, which every client library reports, the Java clients' counts of
records, errors and bytes, and the time Java producers spend committing and
aborting transactions, the only sign of aborts Kafka gives (see
[diagnosis.md](diagnosis.md)): per producer 15 series and 3 per topic it
writes to, per consumer 15 series and 2 per topic it reads. Java clients have about
120 metrics; the per-broker ones (`node.*`) are left out, as there are as
many of them as brokers and their `node_id` attribute clashes with the
broker's own label.

A client pushes to one broker at a time, so its series carry that broker's
`node_id`, `zone` and `instance`. When it moves to another broker, both
expose its series for up to a minute, the time a broker keeps a client's
last push. Queries over clients therefore take the largest value per client
instance before adding up, for example records sent per application:

```promql
sum by (client_id) (max by (client_id, client_instance_id) (
  rate(clients_org_apache_kafka_producer_record_send_total{tenant="acme"}[5m])))
```

Java producers of Kafka 4.3 skip the final push KIP-714 asks for when a
client closes, so what a producer does in its last push interval before it
closes is not reported, and one that lives shorter than an interval
reports nothing.

The reporter's allow list does not apply to client series; the subscription
bounds how many series each client sends, and the scrape job below bounds how
many clients count.

## Console queries

The console never sends PromQL from the browser. It asks for named queries
(`internal/metrics`): bytes in and out and messages in per topic, each
topic's size on the brokers and in tiered storage, each consumer group's lag
in seconds and messages and whether it is capped, the bytes per second each
producer writes to and each consumer reads from each topic, as they report
it themselves, for the topology map, and the cluster's health:
under-replicated, under-min-ISR and offline partitions, active controllers,
and active and fenced brokers, summed over the brokers or, for the
controller's counts, taken from the active controller. The server writes the
PromQL and always selects the signed-in customer's `tenant`, with any topic
or consumer group quoted as a label value. The end-to-end test runs every
named query against the local VictoriaMetrics.

## Relabel rules

`deploy/base/victoria-metrics/scrape.yaml` scrapes port 9404 of every pod
that Strimzi labels as a Kafka node and that carries `changeport.io/tenant`,
in two jobs: `kafka` takes the broker's own series and `kafka-clients` the
`clients_*` series of client telemetry.
A pod without that label is not scraped at all, so no Kafka series can exist
without a tenant; `hack/metrics-test.sh` checks this in every end-to-end run.
The rules then:

- copy `changeport.io/tenant` into `tenant`, `strimzi.io/cluster` into
  `cluster` and `topology.kubernetes.io/zone` into `zone`;
- take `node_id` from the end of the pod name, and set `instance` to the pod
  name;
- add `env` to every series;
- drop the JVM and process metrics the reporter always exports, except heap
  memory, garbage collection, threads, CPU and open files;
- keep request latency only for produce and fetch requests.

## Allow list

The Strimzi Metrics Reporter on each broker only exports what the allow list
in the provisioning template
(`internal/provisioning/templates/customer-cluster.yaml.tmpl`) names. Its
patterns match the metric name before Prometheus appends `_total` to
counters. They cover:

- **Health:** under-replicated, under-min-ISR and offline partitions, ISR
  shrinks and expands, leader and partition counts, the active controller,
  fenced brokers, offline log directories and the broker state.
- **Usage per topic:** bytes in and out, messages in, produce and fetch
  requests and failures, and tiered storage copies, fetches, lag and size,
  plus the log size of each partition on the broker.
- **Writes per custom source:** the produce byte rate of each user with a
  quota, which only custom sources' users have.
- **Load:** request rates by API, produce and fetch latency, network and
  request handler idle time, connections per listener and consumer group
  counts.
- **JVM and process:** heap memory, garbage collection, threads, CPU and
  open files.

Changing the allow list restarts every customer's brokers, one at a time per
cluster. Strimzi 1.3.0 set it on running brokers instead, as a cluster-wide
dynamic config, which still wins over the template's on a cluster that ever
ran 1.3.0: recreate such a kind cluster (`just dev-down dev-up`), or its
brokers ignore changes to the list.

Without an allow list an idle single-broker cluster exports about 8,500
series, most of them latency histograms for every request type; with it,
about 240, of which 100 are the log sizes of the internal topics.

## Cardinality

Measured on kind with Kafka 4.3.1, a broker sends:

- about **135** series that do not depend on topics;
- **8** series per topic with traffic on that broker;
- **1** series per partition replica it holds.

The internal topics alone add 100 partitions (`__consumer_offsets` and
`__remote_log_metadata`, 50 each).

The design partner's cluster, with 3 brokers and an assumed 20 topics of 6
partitions at replication factor 3, holds (20 × 6 + 100) × 3 = 660 partition
replicas, 220 per broker. Each broker then sends about 135 + 220 + 22 × 8 ≈
530 series, and the cluster about **1,600**.

Consumer lag adds 7 series per consumer group and topic it reads, capped at
2,000 pairs per cluster: 20 groups reading 3 topics each add 420 series.

Fifty such clusters come to about **100,000** active series. With the
brokers scraped every 30 seconds and the agents every 15, that is about
4,100 samples per second, well below the one million samples per second
VictoriaMetrics recommends single-node for, and about 100 MB of memory for
the active series. Customers ten times larger
would still fit comfortably; the first limit to watch is the number of
partitions, since every partition replica is a series.

`hack/metrics-test.sh` fails when a broker in the end-to-end test sends more
than 1,000 series, which catches an allow list that lets too much through.

Client telemetry depends on how many clients a customer runs and how often
they restart, since every start brings a new `client_instance_id`. The
design partner's assumed 30 client instances come to about 750 series per
cluster. The `kafka-clients` scrape job takes at most **2,000** unique series
per broker in 24 hours (`series_limit`), of the customer's own clients: it
drops the platform's, which connect with certificates (`User:CN=...`), which
nothing reads, and whose schema registry clients take a new client ID at
every start: on kind they had used up the limit, and a customer's new
clients showed nothing. Past the limit, VictoriaMetrics drops new client series, the
broker's own series are unaffected, and
`scrape_series_limit_samples_dropped` counts what was dropped. Alert on
`scrape_series_current / scrape_series_limit > 0.9` before customers reach
it. At the limit, 50 three-broker clusters would add 300,000 series; at the
expected numbers, about 40,000.
