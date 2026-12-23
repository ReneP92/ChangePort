# The change timeline

When something changes in a customer's cluster, the console shows it on a
timeline over its graphs: a lag spike sits next to the rebalance or the
configuration change that caused it. The overview shows every change over
its throughput graph; a topic's page shows the topic's changes, and a
consumer group's page the group's and those of the topics it reads. Broker
restarts, which affect everything, show everywhere.

## What the timeline shows

| Change | Recorded by | When it shows |
| --- | --- | --- |
| A topic created or deleted, in the console or by a client | The Kafka agent, and the console, which names who did it | Within 30 seconds |
| A topic's configuration changed, such as its retention | The Kafka agent, and the console for retention changed there, which names who did it | Within 30 seconds |
| A topic given more partitions | The Kafka agent, and the console for partitions added there, which names who did it | Within 30 seconds |
| An ACL added or removed | The Kafka agent | Within 30 seconds |
| A consumer group rebalanced: members joined, left or rejoined | The Kafka agent | Within 30 seconds |
| A consumer group moved by an admin, or created to replay another's topics ([console.md](console.md#moving-a-consumer-group)) | The console, which names who did it | At once |
| A broker restarted: a rolling update, a certificate renewal, a crash, or its pod replaced | The provisioner | At once |
| The brokers started or stopped throttling a client | vmalert, Alertmanager and the provisioner | Within a minute or two, stamped with when it started and stopped |
| A Snowflake destination's table started landing, stopped, with why, or catches up again, a resync replaced its rows, or the destination was paused or resumed ([snowflake.md](snowflake.md)) | The provisioner | Within seconds of the sink's report; a resync stamped with when it finished |
| A Postgres source table's columns or key changed, with what that does to the topic's consumers ([cdc.md](cdc.md#schema-changes)) | The provisioner | Within about a minute of the first row change after the `ALTER TABLE`, as Debezium registers the new schema only then |
| The schema of a topic custom sources write changed, with what that does to its consumers ([custom-sources.md](custom-sources.md#schema-change-warnings)) | The provisioner | Within about a minute of a program registering it |
| A hanging transaction on a topic Kafka Connect writes, which the platform ended ([cdc.md](cdc.md#hanging-transactions)) | The provisioner | At once, about 2 minutes after the transaction hung |

Changes are found by comparing the cluster from one look to the next, so a
change the agent finds is stamped with when it found it, up to 30 seconds
after it happened. The agent leaves the platform's own topics, groups and
users out, as the console does, and the tiered storage it turns on itself.

### Throttling

The brokers throttle a client that exceeds a quota: they delay its
requests. Clients report how long they are throttled themselves (KIP-714),
so throttling shows for clients of Kafka 3.7 and newer, and of librdkafka
2.5 and newer. Any throttling at all marks the timeline, unlike the
`ClientThrottled` alert, which has a threshold ([alerts.md](alerts.md)).

## How it works

For operators:

- **The store** is VictoriaLogs (`deploy/base/victoria-logs`), next to
  VictoriaMetrics in the `metrics` namespace, and kept as long: 30 days. Each
  event is a log entry in its customer's stream (`tenant`), with its `kind`,
  a plain-language `_msg`, and what it is about: `topic`,
  `consumer_group`, `broker`, `client_id`, `table`, or `destination` and
  `table`. A group's change of members
  carries `rebalance` when the group had members before and after it, as
  opposed to starting or emptying, which the diagnoses count
  ([diagnosis.md](diagnosis.md)). Its NetworkPolicy lets only the
  Kafka agents, the provisioner and the console reach it.
- **The Kafka agent** of each customer compares the cluster's topics, their
  own settings, its ACLs and its consumer groups' members every 30 seconds
  (`internal/agent/changes.go`); its first look after it starts only sets
  the baseline.
- **The provisioner** watches the Kubernetes Events Strimzi records when it
  restarts a broker (`StrimziInitiatedPodRestart`), which say why, and the
  brokers' pods, for a Kafka process that exits and a pod replaced without
  Strimzi (`internal/controller/brokerevents.go`). It also receives the
  timeline's alerts (`deploy/base/alerting/rules/timeline.yaml`), which
  Alertmanager sends only to it, and records when each fired and resolved.
  It compares each update of a Snowflake destination with the one before
  (`internal/controller/destinationevents.go`): its tables' states, their
  resyncs and its own state. What changed while the provisioner did not
  run goes unrecorded. A table's events name its destination, the source
  table and its topic, so they show on the topic's page too. The source
  controller records each new version of a source table's schemas, which
  it compares with the one before once a minute
  (`internal/controller/schemachanges.go`); its events name the table and
  its topic, so they show on the topic's page and on the pages of the
  groups that read it. The transactions controller records each hanging
  transaction it ends (`internal/controller/transactions.go`), naming its
  topic.
- **Writers never wait for the store:** each keeps events in memory and
  writes them in batches, again while VictoriaLogs is down, up to 10,000
  events (`internal/events`). The `changeport_events_*` metrics count what
  was written, dropped and failed.
- **The console** reads a customer's events for the graph's range, always
  in the signed-in customer's stream, and drops the agent's record of a
  topic the console created, deleted, gave partitions or changed the
  retention of itself, whose record names who did it.

To read a customer's events directly:

```bash
kubectl -n metrics port-forward svc/victoria-logs 9428
curl -s localhost:9428/select/logsql/query -d 'query={tenant="c-7f3k2q"} _time:1h | sort by (_time) desc'
```
