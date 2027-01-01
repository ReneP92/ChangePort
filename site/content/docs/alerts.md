# Alerts

Changeport watches how your applications use your cluster, and alerts you
when something looks wrong: a consumer group that falls behind or stops,
clients that are throttled, requests that fail, Postgres sources that hold
back your database, and Snowflake destinations whose tables fall behind or
stop. This page says what each alert means and what to do.

These alerts are about your applications, your sources and your
destinations. Changeport's
operators are paged about the cluster itself, such as a broker that is
down, and act on it.

## Where alerts show

Every alert shows in the console as it fires and clears: at the top of the
overview, as a badge on the topic, consumer group or destination it is
about, at the top of a destination's page, and on the **Alerts** page, which
the sidebar counts them next to. That a destination's tables stopped shows
on the overview and the Alerts page; the destination's page and list show
each stopped table, with why, instead.

Admins choose on the Alerts page where else alerts go, any or all of:

- **Slack:** an incoming webhook URL (`https://hooks.slack.com/...`), which
  posts to the channel it was made for, when an alert fires and when it
  resolves.
- **PagerDuty:** the routing key of an Events API v2 integration. Alerts
  raise incidents, and resolve them.
- **Webhook:** an HTTPS URL that receives
  [Alertmanager's webhook payload](https://prometheus.io/docs/alerting/latest/configuration/#webhook_config)
  as JSON, once when an alert fires and once when it resolves.

Each alert links to its section of this page. The console keeps your
receivers' secrets where nobody can read them back, the console included:
to change one, enter it again.

## Thresholds

Admins set when the alerts about your applications,
[Postgres sources](#postgres-sources), [custom sources](#custom-sources) and
[Snowflake destinations](#snowflake-destinations) fire, on the Alerts page,
and can turn each one off. Changes take effect within two minutes.

| Alert                                     | Fires when                                                                                                                                                     | Default    |
| ----------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- |
| A consumer group falls behind             | Its oldest unread message on a topic is older than the threshold, for a minute                                                                                 | 10 minutes |
| A consumer group is stuck                 | It has not committed on a topic for longer than the threshold, while messages wait for it and keep arriving                                                    | 15 minutes |
| A client is throttled                     | The brokers delay its requests for longer than the threshold at a time, for 5 minutes                                                                          | 100 ms     |
| Requests fail                             | More than the threshold of a topic's requests, or of a producer's messages, fail, for 5 minutes                                                                | 5%         |
| A source is behind its database           | A source has not read everything its database wrote for longer than the threshold, for 5 minutes                                                               | 15 minutes |
| A source holds back a lot of history      | A database without `max_slot_wal_keep_size` keeps more of the source's history than the threshold, for 30 minutes                                              | 20 GB      |
| A source's slot is filling up             | A database with `max_slot_wal_keep_size` keeps more of the source's history than the threshold's share of that limit, for 10 minutes                           | 50%        |
| A schema change can break consumers       | A Postgres source's table, or a topic custom sources write, changed in a way that breaks consumers, until an admin acknowledges it; this one is only on or off | On         |
| A source has numbers that can't be stored | A Postgres source read `NaN` or an infinite number in a `numeric` column, until a day after the last one; this one is only on or off                           | On         |
| A destination's table is behind           | A table has not caught up with its source for longer than its destination's pace plus the threshold, for 5 minutes                                             | 30 minutes |
| A streaming table is behind               | A table of a streaming destination, or the source it follows, is behind for longer than the threshold, for 30 seconds                                          | 1 minute   |
| A destination's table stopped             | A table is stopped, for 5 minutes; this one is only on or off                                                                                                  | On         |

## A consumer group falls behind

The group's oldest message on a topic that it has not read yet is older
than your threshold (`ConsumerGroupLagHigh`). The consumer groups card on
the overview shows the same lag. A group falls behind when its consumers
are slower than its producers, or not running.

- Check that the group's consumers run and are not restarting.
- Compare how fast messages arrive on the topic with how fast the group
  reads them. A group with fewer consumers than the topic has partitions
  can add some.
- A burst of messages can put a healthy group behind for a while. Raise the
  threshold if that is normal for the topic.

The console's diagnoses often say why, such as
[a consumer group that can't keep up](troubleshooting/consumer-too-slow.md).
See [Lag, in time](consumer-groups.md#lag-in-time).

## A consumer group is stuck

The group has not committed its position on the topic for longer than your
threshold, while messages wait for it and new ones arrive
(`ConsumerGroupStuck`). Its consumers are stuck on a message, crash on it
before they commit, or are gone.

- Look for a consumer that fails on the same message again and again, and
  fix or skip that message.
- A group that no longer exists in your applications keeps its position
  and its lag. Delete the group once you no longer need it.

See also [a consumer group has stopped consuming](troubleshooting/nobody-consuming.md).

## A client is throttled

The brokers delay a client's requests because it exceeds a quota
(`ClientThrottled`). Clients report the delay themselves, so this alert
works for clients of Kafka 3.7 and newer, and of librdkafka 2.5 and newer,
such as the Python and Node.js clients.

- Check whether the client sends or reads far more than usual, such as a
  replay or a loop.
- Spread the work over more time, or contact us if your traffic has grown
  for good.

## Requests fail

The brokers refuse a share of a topic's requests to write or read
(`TopicRequestErrors`), or a producer fails to send a share of its messages
(`ClientRecordErrors`). Common causes are messages larger than the topic
allows, a client without permission, or a client that keeps reconnecting.
Your clients' logs say why each request failed.

See [messages refused as too large](troubleshooting/oversized-messages.md)
and [a producer's messages fail](troubleshooting/producer-errors.md).

## Postgres sources

These alerts are about a [Postgres source](postgres.md) and the database it
reads. You set the thresholds of the first three, and turn the table change
alert on or off, as [above](#thresholds); the others are fixed.

### A source holds back a lot of history

Your database has no `max_slot_wal_keep_size`, and keeps more change history
(WAL) that the source has not read yet than your threshold, 20 GB unless
you changed it, for 30 minutes (`PostgresSourceRetainedWALHigh`). A paused,
failed or slow source makes it grow, on your database's disk, with nothing
to stop it.

- Check the source's page: is it paused, failed, or behind?
- Set `max_slot_wal_keep_size`, so that the history can never fill your
  disk. See
  [Keeping your database safe](postgres.md#keeping-your-database-safe).

### A source's slot is filling up

Your database's `max_slot_wal_keep_size` limits how much history the source's
replication slot may keep, and the slot keeps more of it than your
threshold, half of the limit unless you changed it, for 10 minutes
(`PostgresSourceSlotFilling`). Past the limit, the database invalidates the
slot, and the source has to copy its tables again.

- Check the source's page: is it paused, failed, or behind?
- If the source is behind because the database changes faster than usual,
  raise the limit, if the disk has room, until it catches up.

### A source is behind its database

The source has not read everything your database wrote for longer than your
threshold, 15 minutes unless you changed it, for 5 minutes
(`PostgresSourceBehind`). The changes since wait in your database, and the
source's page says since when.

- The database may change faster than the source can stream, often during a
  large batch update. The source usually catches up once the batch is done.
- The source may not be able to read at all: check that its role still has
  the `REPLICATION` attribute, and can still connect from Changeport's
  addresses, which the source's page lists.
- If neither explains it, or it keeps falling further behind, contact us.

### A source has stopped reading its database

For about 35 minutes, the source has written nothing to Kafka, not even the
heartbeat it writes every 10 seconds, while the history its slot keeps grows
(`PostgresSourceStalled`). It has not failed: something keeps it from
reading, most often its connection to the database, and it keeps trying
again, while changes wait in your database. We are told too.

- Check that the source's role still has the `REPLICATION` attribute, and
  can still connect from Changeport's addresses, which the source's page
  lists.
- If both are fine, contact us.

### Changeport can't reach a source's database

Changeport has not been able to read the source's replication slot for more
than 15 minutes (`PostgresSourceDatabaseUnreachable`), so nobody sees
whether the history it holds back grows.

- Check that the database runs, and still accepts connections from
  Changeport's addresses, which the source's page lists.
- Check that the role's password has not changed, and that the database's
  TLS certificate is still valid.

### A table's change can break consumers

Tables of the source changed their columns or key in a way that makes the
apps reading their topics fail, or read wrong values
(`PostgresSourceSchemaChangeBreaking`), and no admin has acknowledged the
change yet. Changes that only some messages can trip, such as a column that
now allows null, show on the source's page too, but raise no alert.

- **Fail:** a column changed type, such as `integer` to `bigint`, or a column
  that doesn't allow null and has no default was dropped. Apps still
  decoding with the previous schema can't read the new messages.
- **Read wrong values:** a `numeric` column's scale changed, so apps that
  read with a fixed schema can read values off by a factor of 10 or more,
  on either schema; a
  `timestamp` or `time` column's precision changed between milliseconds and
  microseconds; or a column was renamed, which reads as dropped and added,
  so its values go missing.
- **The key changed:** the primary key's columns changed, so a row's changes
  now go under a new key.

The source's page in the console shows each table's changes, with the
consumer groups that read its topic. Check that those apps decode each
message with the schema it was written with, as Confluent's deserializers
do, then acknowledge the changes there; an admin of your organization can.
[Changing a table's columns](postgres.md#changing-a-tables-columns) says
how to make such changes safely.
The alert resolves within two minutes of the last of the source's breaking
and dangerous changes being acknowledged, and each topic's page keeps every
change under Changes.

### A source has numbers that can't be stored

Columns of the source had `NaN` or an infinite number in the last day
(`PostgresSourceNumbersLeftOut`), which Kafka's decimals can't hold. In an
ordinary column the value arrived as null. In a table's primary key, the whole
row was left out. Everything else keeps syncing.

- The source's page names each table and column, and when it last happened.
- [Numbers that can't be stored](postgres.md#numbers-that-cant-be-stored)
  says how to replace them, and how to keep new ones out.

The alert resolves a day after the last one. If your data has them on
purpose, turn the alert off on the Alerts page; the source's page shows them
still.

### A source has been paused for a day

The source has been paused for a day (`PostgresSourcePausedLong`). A paused
source keeps its place, so your database keeps every change since it
paused. Resume it, or delete it if you no longer need it.

## Custom sources

See [Custom sources](custom-sources.md) for how they work.

### A topic's change can break consumers

A program that writes the topic registered a schema whose change the
registry's rules allow, but that makes the apps reading the topic read wrong
values (`CustomSourceSchemaChangeBreaking`), and no admin has acknowledged
the change yet. Changes that only some messages can trip, such as a new value
of an enum, show on the source's page too, but raise no alert.

- **A decimal's scale changed,** so apps that read with a fixed schema can
  read values off by a factor of 10 or more, on either schema.
- **A timestamp or time changed** between milliseconds and microseconds, so
  those apps can read another time.
- **A field was renamed,** which reads as removed and added, so its values go
  missing: apps read the field's default instead.

The page of each custom source that writes the topic shows the changes, with
the consumer groups that read it. Check that those apps decode each message
with the schema it was written with, as Confluent's deserializers do, or undo
the change in your program. Then acknowledge it on the page of any of them; an
admin of your organization can.
[Changing a topic's schema](custom-sources.md#changing-a-topics-schema) says
how to make such changes safely.

## Snowflake destinations

These alerts are about a [Snowflake destination](snowflake.md), one alert
per destination however many of its tables it is about, as what holds one
table up often holds up all of them. The destination's page shows each
table, how far behind it is, and why one stopped. You set each, as
[above](#thresholds).

### A destination's table is behind

A table of the destination has not caught up with its source for longer
than the destination's pace plus your threshold (`SnowflakeTableBehind`).
A table catches up [once each pace](snowflake.md#how-often-tables-catch-up),
so a table of a destination that catches up every hour is up to an hour
behind by design; the threshold is on top of that. Its warehouse table keeps
what it had, and the changes since wait in Kafka. A table with no changes
waiting has everything, and never alerts, however long ago its last change
was.

- A large first copy or resync, or a burst of changes, takes longer to
  land, and the table catches up once it is done.
- A warehouse that is small, or busy with your own queries, makes each
  catch-up slow: give the destination a larger warehouse, or one of its
  own.
- If neither explains it, contact us; we are told when a table is two
  hours later than its pace.

### A streaming table is behind

A [streaming](snowflake.md#how-often-tables-catch-up) destination is behind
for longer than your threshold (`SnowflakeStreamBehind`): changes have
waited for a table that long, or the Postgres source has not read its
database for that long. The alert says which of the two it is. It fires
within about 3 minutes, and stays silent while a table is copied for the
first time or resynced, and while you pause the destination or its source.

- **A table is behind its source:** a burst of changes, or resuming a paused
  destination, takes a while to land, and the alert clears once it has. A
  warehouse that is small, or busy with your own queries, lands changes more
  slowly than they arrive: give the destination a larger warehouse, or one
  of its own.
- **The source is behind its database:** open the source's page, which says
  whether it failed and whether it reaches the database; see
  [a source is behind its database](#a-source-is-behind-its-database).
- If neither explains it, contact us.

### A destination's table stopped

Tables of the destination stopped (`SnowflakeTableStopped`), as when the
account no longer lets Changeport in, or a change cannot land. The
destination's page says why for each table, and what to do; see
[When a table stops](snowflake.md#when-a-table-stops). A stopped table's
changes wait in Kafka for as long as its topic keeps them, and land once it
resumes.

### A destination's row counts differ

Tables of the destination have fewer or more rows in Snowflake than in
Postgres (`SnowflakeRowCountsDiffer`). Changeport
[counts both](snowflake.md#row-counts) about once a day, and counted twice
before telling you. We are told at the same moment, and look into it at once.

The destination's page says which table, how many rows are missing or too
many, when both were counted, and which ranges of keys they are in, where the
key is a number, a UUID or a date.

- **Did somebody change the warehouse table?** Rows deleted from it or
  inserted into it by hand count as a difference. Snowflake's query history
  says who did.
- **The saved copy:** before it told you, Changeport saved a copy of the
  warehouse table beside it, which the page names. It shows what was wrong
  even after the table is repaired. Snowflake bills its storage only for what
  the table has changed since, and Changeport drops it after 14 days.
- **To repair the table,** [resync](snowflake.md#resyncing-a-table) it: it
  then holds what Postgres has, and the alert ends with the check that
  follows. The saved copy stays.

The alert goes on while you pause the destination, as the rows still differ.
Turning it off silences it for you only.
