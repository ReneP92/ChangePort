# Show within a minute whether a destination is behind its source (CHA-122)

Approved on 2026-12-25. Detection only: a streaming mode is CHA-141, and
comparing row counts is CHA-142.

## Why

"Behind" on a destination's page is the time since a table last caught up,
so a quiet table looks behind, and a Postgres source that stopped reading
looks up to date. A customer wants to know, within a minute of a change in
the source, whether each warehouse table has everything.

## What the customer sees

"Behind" becomes "Status" on each table's row; the destinations list shows
the worst of its tables, and the map uses the same words.

```
orders      Up to date
customers   About 240 changes waiting, oldest 4 minutes · next catch-up in 6 minutes
invoices    Late: about 1,900 changes waiting · last caught up 52 minutes ago
payments    Can't confirm: the source hasn't read its database since 10:42
```

| State | When, the first that holds |
| --- | --- |
| none | The destination is paused or being deleted, or the table refused or stopped: its own label says so |
| Late | The last catch-up, or without one the start of landing, is longer ago than the pace plus the customer's threshold, and the table is not known to have nothing waiting |
| Starting | It has not caught up once yet, or its existing rows are still being copied or could not be |
| SourceBehind | The source has not confirmed what its database held 20 seconds ago |
| Unknown | The lag or the slot was last measured over 45 seconds ago, or never |
| Waiting | Changes wait in Kafka |
| Unknown, again | Nothing waited, but that was measured before the source last recovered |
| UpToDate | None of these |

- A missing measurement never shows as "Up to date", and never silences the
  Late state or its alert.
- A failed catch-up is said at once, next to the state.
- Counts are of Kafka messages, so they read "about": a delete is two, its
  change and its tombstone.

## How it works

1. **Kafka to Snowflake.** The agent already measures the lag of each
   destination's consumer group. It does so every 15 seconds instead of 30,
   the agent and the sink are scraped every 15, and up to 16 offsets are
   counted from the batches' headers, without transaction markers. Each
   series says when it was measured.
2. **Postgres to Kafka.** Every 15 seconds the source controller notes where
   the database's WAL ends, and whether the slot confirmed the positions
   noted before. One unconfirmed for 20 seconds makes the source behind. A
   position not yet confirmed at the next check is looked at again 5 seconds
   later. The result goes into the source's status, which the controller
   already writes with each reading and the console already reads, so it
   does not wait for a scrape; a metric carries it to the alert.
3. **Heartbeat.** A source's heartbeat goes from every 60 seconds to every
   10: the slot confirms a change only at the next one.
4. **Next catch-up.** The sink exports when it is due.
5. **One rule.** One Go function decides the state for the page, the list
   and the map; the alert's expression says the same.

No step reads Snowflake, so none adds to its cost.

## Within a minute

Calculated; what the browser test measured is in [snowflake.md](../../snowflake.md#whether-a-table-has-everything):

| What changed | Steps, at worst | Total |
| --- | --- | --- |
| A change waits in Kafka | lag 15 s, scrape 15 s, page 10 s | 40 s and a few seconds of work |
| The source stopped reading | check 15 s, unconfirmed 20 s, page 10 s | 45 s and a few seconds of work |

Measured on kind before the design:

| Test | Result |
| --- | --- |
| 60-second heartbeat | 7 of 8 writes confirmed after 47 to 54 s, one after 11 s |
| 10-second heartbeat | 2.9, 3.0 and 3.5 s, only three readings before the operator put the interval back |
| Role without `REPLICATION` | Nothing confirmed for 3.5 minutes, while the phase stayed Streaming and Debezium's metrics were gone |

## Alerts

- `SnowflakeTableBehind` and the operators' `SnowflakeDestinationFarBehind`
  leave out tables known to have nothing waiting.
- `PostgresSourceBehind` reads the new signal instead of Debezium's lag, so
  that it also fires for a source that stopped reading.
- Thresholds and waits stay: 30 minutes for tables and 15 for sources by
  default, then 5 minutes. Alerts are slower than the page by design.
- `PostgresSourceStalled` stays: it says the source stopped, not that it is
  slow, and does not depend on the customer's threshold.

## Approaches

- **The slot's confirmed position and the existing lag (chosen).** No access
  or tables beyond today's, and it shows a source that hangs or cannot
  connect.
- **Debezium's own lag metric.** Nothing to build, but it goes with the task,
  so a stuck source shows nothing.
- **A marker table in the customer's database.** Measures end to end, but
  needs write access that customers do not give today.

## Limits and costs

- Changes still in Postgres cannot be counted, or told per table: only since
  when they may be missing.
- For custom sources only what reached Kafka counts, not what a program
  failed to send.
- Each source's database gets a connection every 15 seconds instead of 60,
  and a small WAL record every 10 seconds instead of 60.
- The source's status is written every 15 seconds instead of 60.
- Existing connectors restart once, when their heartbeat changes.

## Risk to measure first

Debezium 3.7 now and then loses a table copy's signal in a race with its
streaming thread (docs/cdc.md, debezium/dbz#1330). Its streaming loop touches
the copy's window on every idle poll, not only at heartbeats, so a faster
heartbeat should not matter much; that comes from reading its code. The plan
measures it before anything is built on the 10 seconds.
