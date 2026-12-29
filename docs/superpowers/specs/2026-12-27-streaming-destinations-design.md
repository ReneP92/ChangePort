# Stream changes into Snowflake within a minute (CHA-141)

Approved on 2026-12-27, with streaming tables going without Time Travel.
The build plan is [2026-12-27-streaming-destinations.md](../plans/2026-12-27-streaming-destinations.md).

## Why

A Snowflake destination catches up on a timer, at best about every minute, so
a change can wait a minute and then the time its load takes. Customers whose
dashboards or product features run on Snowflake need it to follow the source
continuously, as with Artie, and to hear quickly when it does not.

## Goals

- A customer chooses streaming or batch for each destination, and switches
  later without losing or repeating a change.
- **Target:** with a few busy tables, a change is in Snowflake 10 to 15
  seconds after its commit. An estimate, to be measured before the site or
  the console says it.
- **Promise:** within a minute in normal operation, which is a running source
  and sink, a warehouse that is not overloaded, and no first copy, resync or
  backlog in progress.
- Exactly once through restarts and failures, as in batch.
- An alert soon after a table is more than a minute behind.
- The customer sees the cost before choosing.

**Not included:** history tables, removing deleted rows, an interval of the
customer's own, Snowpipe Streaming, and other warehouses than Snowflake.

**A failure even if it works:** a sink that loses or repeats a change to be
faster; batch destinations that get slower or dearer; a storage bill the
customer was not told about.

## What the customer sees

The wizard and the destination's page keep one choice, with streaming first.
It replaces "About every minute", which costs about the same for a busy
source. Every 15 minutes stays the default.

```
How often tables catch up
(•) Streaming                          ( ) Every 5 minutes
    Changes land as they arrive            About 150 credits a month
    About 730 credits a month for a    ( ) Every 15 minutes
    source busy around the clock,          About 50 credits a month
    less if it has quiet hours         ...
```

A table's status:

| State | Text when streaming |
| --- | --- |
| UpToDate | Up to date |
| Waiting | About 240 changes landing, oldest 8 seconds |
| Late | Late: about 1,900 changes waiting · last caught up 3 minutes ago |
| The others | As today |

"Next catch-up" is not shown, as there is none to wait for.

## How it works

1. **Setting.** The destination gets `mode`, `Batch` (the default) or
   `Streaming`, next to `intervalSeconds`, which only batch uses and which
   stays stored while streaming. The console no longer offers 60 seconds, and
   its API refuses it.
2. **What starts a table.** While streaming, the sink asks Kafka once a
   second, in one request, where the destination's topics end. A table starts
   when it has something new and last started at least 15 seconds ago; the one
   whose changes have waited longest goes first. The first change after a
   quiet spell starts at once.
3. **What a start does.** Today's catch-up of one table: read from the
   position in Snowflake to the end, fold, load, and merge with the position
   in one transaction. Streaming changes when it runs, not what it does.
4. **Several tables at once.** Up to 8 of a destination's tables, each in a
   Snowflake session of its own. Batch destinations keep their two, and
   neither takes the other's turns. A shared limit on the bytes held keeps
   the sink within its container's memory.
5. **Merges that do not wait for each other.** Every merge now locks the one
   offsets table of its destination, so merges run one by one. Each warehouse
   table gets an offsets table of its own, in both modes, with its positions,
   its lock row and its resync's attempts.
6. **Quiet means no queries.** The sink knows from Kafka that nothing is new,
   so it asks Snowflake nothing and the warehouse suspends. What a batch
   catch-up looks up each time (the offsets table, the added columns, old
   copies) is looked up when a session opens or a table's columns change.
   Each check still moves the table's "caught up" time.
7. **Switching.** Both modes use the same positions, so a switch only changes
   when the next catch-up starts. One under way finishes first.
8. **Retries.** A table that fails for a passing reason is tried again after
   5 seconds, then twice as long each time, up to a minute. A stopped table
   is tried every 5 minutes, and at once when an admin checks the destination
   again, skips a message or changes the destination. Otherwise a table that
   lands nothing would keep the warehouse awake.

First copies, resyncs, schema changes, skipped messages and custom sources
work as today.

## The alert

A new customer alert, `SnowflakeStreamBehind`, with its own threshold next to
the others: 1 minute by default, and at least that.

- It fires when a streaming table's oldest change has waited in Kafka longer
  than the threshold, or it has not caught up for that long and is not known
  to have nothing waiting. The page's "Late" follows the same rule.
- It also fires when the Postgres source has not read its database for longer
  than the threshold, and says that this is the reason. The source's own
  alert allows 15 minutes, too slow for a streaming customer.
- **It stays silent** for paused destinations, paused sources, stopped
  tables, first copies and resyncs.
- **It fires** for a source that failed, and for a backlog that takes longer
  than the threshold to clear, as after resuming a destination: the table is
  behind, whatever the reason.
- `SnowflakeTableBehind` still covers a streaming table that never caught up,
  and otherwise only batch.
- **How soon:** within 3 minutes of the commit of the change that waits, by
  calculation at most 2 minutes 45 seconds: the threshold 60, measuring and
  scraping 30, VictoriaMetrics' own delay 30, evaluation 15, and holding for
  30, so that a restarted sink stays silent. The rule is evaluated and the
  provisioner scraped every 15 seconds for that. The message goes out up to
  30 seconds later; one that clears and fires again soon can take 5 minutes.

## Cost

- **Warehouse:** a steady trickle keeps it awake, about 730 credits a month
  on extra small, without Snowflake's overhead, which can cost more than the
  warehouse itself ([measured](#what-it-measured)). Each wake
  after a quiet spell costs about two minutes: its work and the minute before
  it suspends.
- **Storage, new with this design.** A merge rewrites every micro-partition
  it touches, and Snowflake charges for the old ones through
  [Time Travel and Fail-safe](https://docs.snowflake.com/en/user-guide/tables-storage-considerations),
  a day and 7 more by default. Updates scattered over a 1 GB table that
  rewrite all of it every 10 seconds would keep about 69 TB. That is a worst
  case; updates to recent rows touch far less.
- **So the sink creates warehouse tables as transient**, which have no
  Fail-safe, and sets their Time Travel to 0 days while streaming and 1 day
  in batch. A resync rebuilds a table from its source. What is lost:
  Snowflake cannot undo a mistake on a streaming table, and a resync does not
  bring back rows deleted in the source, or messages Kafka no longer has.
  The console says so before a customer chooses streaming.
- **What customers build on the tables:** streams work without Time Travel,
  but Snowflake then
  [keeps old copies for up to 14 days](https://docs.snowflake.com/en/user-guide/streams-intro)
  until the stream is read. Its docs do not say whether dynamic tables work;
  the spike checks. If they do not, the choice comes back for a decision, as
  1 day costs up to an eighth of the worst case above.
- **Snowflake's overhead** (cloud services) is billed only above 10% of a
  day's compute. Thousands of small statements a day may pass that.

## Measure first

A throwaway spike on the Snowflake test account, before anything is built on
these points. It should take 2 to 3 of the month's 20 credits.

The reference load, for the spike and the promise: each busy table has a
million rows of about 1 KB and gets 10 changes a second, half inserts and
half updates scattered over the whole table. One table of ten million rows is
measured besides.

| Question | If the answer is bad |
| --- | --- |
| Do merges of different tables run side by side with an offsets table each? | Merge several tables' batches in fewer, larger transactions, and lower the number of tables we promise a minute for |
| How long does a small round take with 1, 8, 20 and 50 busy tables? | Publish the number an extra-small warehouse keeps within a minute, and advise a larger one above it |
| How much do scattered updates rewrite, merging every 5, 15 and 30 seconds? | Gather for longer than 5 seconds, up to 30 |
| Do a stream and a dynamic table work on a transient table without Time Travel? | Decide again whether to keep 1 day |
| Do the overhead credits pass the free 10%? | Fewer statements per round, then longer gathering |

If the promise of a minute cannot hold for 20 tables at the reference load,
the design comes back for a decision.

### What it measured

On 27 December 2026, on an extra-small warehouse of a Standard edition
account, with the sink's own statements, an offsets table per warehouse table,
at most 8 tables at once and 0 days of Time Travel. The seconds run from a
change being ready to load to its commit, so the source and Kafka come on top.
Each round took 5 minutes, and none of its merges failed.

| Tables | Gathering | Median | 99% within | Slowest | Overhead credits an hour | Credits a month, calculated |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 5 s | 7.1 s | 10.6 s | 12.3 s | 0.26 | 850 |
| 1 of ten million rows | 5 s | 8.0 s | 13.0 s | 14.4 s | 0.25 | 840 |
| 8 | 5 s | 7.1 s | 10.7 s | 12.9 s | 1.97 | 2,100 |
| 8 | 15 s | 14.0 s | 21.9 s | 24.4 s | 0.77 | 1,220 |
| 8 | 30 s | 21.9 s | 36.8 s | 39.1 s | 0.37 | 930 |
| 20 | 5 s | 13.0 s | 24.1 s | 30.1 s | 1.83 | 1,990 |
| 50 | 5 s | 26.1 s | 49.1 s | 53.8 s | 1.84 | 2,000 |

- **Side by side:** nearly every MERGE overlapped another table's, and none
  waited for another's transaction.
- **The minute holds** for 20 tables, and for 50 with little to spare.
- **Rewriting:** a MERGE wrote 0.7 to 1.3 MB in the median round, 2.2 MB at
  most, of 5 sampled a round. Gathering longer did not change that.
- **A stream and a dynamic table work** without Time Travel: a stream gave all
  5,905 changed rows after ten minutes unread, and all again when read in
  between; a dynamic table with a target lag of a minute refreshed
  incrementally each time and ended with the table's rows.
- **The overhead passes the free 10%.** A table's round costs about 0.00037
  credits of cloud services, however few its changes. With 8 busy tables every
  5 seconds that is twice what the warehouse costs. The month is 730 hours of
  the warehouse's credit and the overhead above a tenth of it, for a source
  busy around the clock. Snowflake's metering of the warehouse was not
  readable by the test role, so the total is calculated; the account's monitor,
  which counts all overhead, rose by 2.04 credits in the hour, in line with it.
- **Where the overhead goes,** with 8 tables every 5 seconds: MERGE 23%,
  COMMIT 21%, the lock 15%, the position 13%, the load 13%, the batch table
  10%, the rest 5%. The lock, the load and the batch table may be avoidable.
- **Decided:** tables gather for 15 seconds, not the 5 first planned, which
  costs 8 busy tables about 40% less. Artie's own
  [benchmark](https://www.artie.com/blogs/artie-vs-aws-dms) reports 29.7
  seconds on average, from Postgres to Snowflake, at a far higher rate and on
  a large warehouse.
- **The cleanup needs plain statements:** any `EXECUTE IMMEDIATE` block runs
  on a warehouse, and fails when a resource monitor keeps it off.

## Proof

- **Steady load:** writes to several Postgres tables for 5 minutes; every
  change is in Snowflake within a minute of its commit, and the test reports
  the median and the slowest.
- **Exactly once:** the existing test that kills the sink, Kafka Connect and
  a broker also runs while streaming.
- **Switching:** batch to streaming and back several times under load, then
  rows and values compared with the source.
- **Quiet:** after the last change, no query of the sink's until the next.
- **Large backlog:** several tables at once, with the sink within its memory.
- **Alert:** the sink stopped, and separately the source; it fires in the
  time above. A restart of the sink or a paused source does not fire it.
- **Stopped table:** with changes waiting, it is tried every 5 minutes, and
  at once after an admin's fix.
- **Cost:** one measured hour under steady load and one mostly quiet, from
  Snowflake's own metering. The console and docs then use those numbers.
- **Browser:** choose streaming in the wizard, switch on the page, and see
  each state.

## Approaches

- **Our own merge, started by arriving changes (chosen, for
  speed).** Reuses what is proven exactly once, and costs nothing while the
  source is quiet. Costs an always-awake warehouse for a busy source.
- **Snowflake's serverless compute runs the merge.** Might cost a fraction,
  unmeasured. Needs an account-level privilege from the customer and a second
  proof of exactly once.
- **Snowpipe Streaming.** Cheap loading, but it only adds rows to standard
  tables, so it needs a merge afterwards anyway. No official Go SDK.
- **Only a faster timer.** Smallest change, but wakes the warehouse when
  nothing changed, and tables still wait for each other.

## Constraints

- No customer runs a destination in production, so existing test destinations
  are set up again rather than migrated to the new offsets tables.
- One sink per customer, from the one provisioning template.
- The setup SQL's privileges do not grow.

## Left to the builder

Names of the new tables, metrics and settings beyond those given; how the
memory limit is shared; how sessions are kept and reopened; the exact alert
expression; the order of work after the spike.
