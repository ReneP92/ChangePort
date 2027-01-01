# Prove that no rows are lost on the way to Snowflake (CHA-142)

Approved on 2026-12-30, with partition changes as known differences. Tables
whose deletes lack the primary key are refused since #316, which this needs.

## Why

We promise that every row lands in the warehouse exactly once. Customers
cannot see that for their own tables, and neither can we: until #315, tables
with row-level security arrived with 0 or 30 of their 100 rows while
everything said that the copy was done. CHA-122 says within a minute whether
changes are still on their way. This says whether rows are missing although
everything seems to have landed.

## Goals

- Each table of a Postgres source is counted in Postgres and in Snowflake,
  about daily, and the two counts are compared exactly, whatever is being
  written meanwhile.
- The console shows each table's last result, and when it was.
- A confirmed difference reaches the customer and us at the same time, with
  its evidence saved before a resync can replace the rows.
- It works for a table of a billion rows as for one of a hundred, and the
  customer's database never sees a long query or a long transaction.

**Not included:** comparing values; custom sources, which have no table to
count; other warehouses; saying which rows are missing, only how many and,
where possible, in which range of keys; starting a resync by itself.

**Failures even if it works:** false alarms, after which nobody believes the
true one; a customer's database that slows down; "not checked" shown as if it
were fine.

**What equal counts do not prove:** that values match, or that no row is
missing while another is one too many. The console and the docs say "row
counts match", never "identical".

## What the customer sees

On the destination's page, each table has its last check:

| Result | Text |
| --- | --- |
| Match | 1,204,311 rows in both · checked today at 03:10 |
| Checking | Counting rows, about 40% |
| Being confirmed | Row counts differ, counting again to be sure |
| Missing rows | 70 rows missing in Snowflake · checked today at 03:10 |
| Extra rows | 12 rows too many in Snowflake · checked today at 03:10 |
| Known difference | 1,204,311 rows, and 310,000 more in Snowflake since the table's partitions changed, noticed on 3 January · checked today at 03:10 |
| Not checked | Not checked: a policy hides rows from Changeport's role · last matched on 28 December |
| No check yet | Not checked yet |

- A difference opens to both counts, when they were taken, the ranges of keys
  it is in, the name of the saved copy, and a "Resync table" button for
  admins, which asks for the existing resync (CHA-99).
- "Check now" for admins, per table. It also has the table catch up at once,
  so that a destination with a slow pace answers within minutes.
- "Not checked" always says why, and never looks like a match. It does not
  replace a difference found before, which stays shown, and its alert firing,
  until a check matches.

## How it works

### One run for one table

The sink does it, as it already reads the topics and Snowflake. It gets one
more connection, to the source's database.

1. **Before:** the run checks that the role reads every row
   (`read_access`, #315) and that the publication has no row filter for the
   table. It notes the topic's offset of 10 minutes earlier, `start`.
2. **Count Postgres in pieces.** Each piece is one short query, which walks
   the primary key's index from where the last piece ended:
   `SELECT count(*), <last key>, pg_current_snapshot() FROM (SELECT <key>
   FROM t WHERE <key> > $1 ORDER BY <key> LIMIT n) q`. The snapshot says
   exactly which transactions this piece saw.
3. **Wait until Snowflake has it all.** The run notes the end of the
   database's WAL (`pg_current_wal_insert_lsn()`, as a commit may be visible
   before its WAL is written), waits until the source's slot has confirmed it, notes the
   topic's end, and waits until the table's position in Snowflake is past
   that end.
4. **Count Snowflake once,** the rows not marked deleted and the table's
   position `P`, in one statement, right after a catch-up, while the
   warehouse is awake.
5. **Account for what the pieces missed.** The run reads the topic from
   `start` to `P`. A change whose transaction a piece's snapshot saw is in
   that piece's count already. Otherwise an insert adds one and a delete
   takes one away; updates count nothing, and a changed key arrives as a
   delete and an insert.
6. **Compare:** the pieces' sum plus those changes must equal Snowflake's
   count.

**One comparison per change.** Later pieces see every transaction that
earlier ones saw. So each transaction has a first piece that saw it, and a
change is missing exactly if its key is at or below the end of the piece
before that one. A transaction no piece saw is missing whatever its key.

**Postgres compares the keys,** in batches, for the changes made during the
run whose key matters. It sorts text by the column's own collation, which
nothing else reproduces reliably. That makes every key type work the same
way: numbers, text, UUIDs, dates and keys of several columns.

**Why 10 minutes earlier:** a change can reach Kafka shortly before its
transaction becomes visible in Postgres, as while a commit waits for a
synchronous standby. Reading from earlier is always safe, as changes a piece
saw are left out. A standby gone for longer, with commits waiting for it all
that time, can still make a check wrong.

### Partitions

Postgres publishes nothing when a partition is dropped, detached, attached or
truncated by itself (reproduced on 18.6: no message for any of the four). So
Snowflake keeps the rows of a dropped partition, which many customers want,
and lacks those of one attached with rows in it.

- Each check notes a digest of the table's partitions and of which storage
  each has, which a truncate changes. The list itself would not fit in the
  status: 200 tables of a thousand partitions are several megabytes. So the
  console says that the partitions changed, not which.
- The first digest is noted while the table is still being copied, so that a
  partition dropped before the first check does not raise an alert.
- A difference that was confirmed before stays one: only a resync or a match
  ends it, never a partition change after it.
- If they changed since the last check so that it explains why the counts now
  differ, the difference is **known**: it is shown with its reason, and does
  not alert.
- New partitions explain a difference only if they came with rows, and then
  only rows that Snowflake lacks. Otherwise a table that gets an empty
  partition every day, as most partitioned by time do, would never alert.
- From then on a check alerts if the difference is not the same, with one
  exception: of the rows Snowflake lacks, fewer may be lacking, as a change of
  one lands it and a delete takes it from Postgres, too. Fewer rows too many
  do alert: lost rows look just like that.
- A resync clears it, as Snowflake then has the source's rows only.
- A loss that happens between the same two checks as a partition change is
  hidden in the known difference, so a table of which a partition is dropped
  every day has no protection. The docs say so.

### Load on the customer's database

- One connection per source, and one table at a time per customer.
- A piece starts at 10,000 rows, and its size then follows the time the last
  one took, aiming at 100 ms, between 1,000 and 100,000 rows.
- After each piece the run rests three times as long as the piece took, so it
  keeps one connection busy a quarter of the time at most.
- Each query is read-only with a time limit of 10 seconds. A piece of 1,000
  rows that still takes longer ends the run as not checked, saying so.
- No transaction spans pieces, so Postgres' cleanup is never held up.

### When

- **First:** as soon as a table's first copy or a resync has landed, so that
  a customer has the proof from the start.
- **Then daily.** Only counting Postgres is one table at a time; runs that
  wait for Snowflake wait side by side. The table checked longest ago goes
  first, so that one of very many is checked later, not never.
- **At the destination's pace:** a run starts so that it is done counting
  Postgres just before the table's next catch-up, and counts Snowflake right
  after it. All the tables due by a catch-up are to be counted before it, so
  the first starts as long before it as they took last time together, and
  half as much again. Only "Check now", and counts that differed once, make a
  table catch up earlier.
- **Tables without changes** have no catch-up to follow. They are counted in
  Snowflake with the destination's next catch-up of another table, or, if
  there is none all day, all together: one wake of the warehouse a day at
  most, whatever the number of tables.
- **Not while** the table is being copied, resynced, stopped or refused, or
  its destination or source is paused. A run that meets one of these, a
  truncate, a changed primary key or a topic made again ends without a
  result, as does one cut short by a restart of the sink. It is tried again
  an hour later.
- **Counting Postgres takes at most** 6 hours, or half the topic's retention
  if that is shorter. The topic must still hold the changes since `start`
  when Snowflake is counted, which a pace longer than the retention does not
  allow. Either ends as not checked, saying so.
- **Several destinations of one source** share the count of Postgres; each
  compares its own count of Snowflake with it.

### When the counts differ

1. The sink writes the copy's name into the status, so that one is never
   forgotten, and at once saves a copy of the warehouse table with Snowflake's
   `CLONE`, `_CHANGEPORT_COUNTED_<KEY>`, before anything is said, as an admin
   may ask for a resync at any time. The table's merges and a resync's replace
   wait meanwhile, as a clone of a table without Time Travel can fail while it
   changes. The copy is transient, like the table. If it still cannot be made,
   the check goes on, and says that no copy was saved.
2. For number, UUID and date keys, it counts Snowflake again in up to 100
   ranges of keys, to see which ranges differ.
3. It counts a second time: only the ranges that differ where it knows them,
   otherwise the whole table. The table catches up for it at once, so that at
   a day's pace a loss is told the same day.
4. **Equal the second time:** the copy is dropped and the table shows a
   match. We keep a log line of both counts, as a first count that is wrong
   is a fault of ours.
5. **Different again:** the table shows the difference, and the alert fires.

A table that differs is checked daily as before, and the alert ends with the
first check that matches, such as the one after a resync. The saved copy is
dropped 14 days after the difference was found. The console says that it is
there, and that Snowflake bills its storage only for what the table has
changed since.

A row access policy or a masking of the deleted mark on the warehouse table
would falsify Snowflake's count. The run then ends as not checked, naming the
policy.

### The alert

`SnowflakeRowCountsDiffer`, one rule for the customer and one for us, over
the same metric and without a delay, so both fire in the same evaluation. The
customer can turn theirs off like their other alerts; ours stays. It names
the destination, and how many tables and rows differ. It keeps firing while the
destination is paused, as the rows are still missing. Neither a known
difference nor a table not checked alerts: the console shows them.

### Where results are kept

In the destination's status, per table: the result, both counts, when, the
differing ranges, the saved copy's name, the partitions' digest, and apart from it why
the last attempt gave no result. "Check now" is an annotation, as asking for a
resync is. The provisioner exports the metric from the status, as the sink's
metrics end when a destination is paused or the sink is down. Our logs and status hold counts
and key ranges of the customer's tables, and no other values. A range of text
keys is never stored.

### Access

- The sink's network policy opens the ports of the customer's sources, to the
  same addresses as the Connect worker's.
- The sink reads the Secret the Connect worker reads, which holds the
  passwords of all of the customer's Postgres sources, and signs in as the
  source's role, which may read the chosen tables. The customer runs no new
  SQL, and sees the same addresses.
- **What that costs in safety:** one more program holds the database's
  password. It already holds the same rows, on their way to Snowflake.

## What it measured

On 30 December 2026: Postgres 18.6 in Docker on a laptop, rows of about 150
bytes, one connection; Snowflake on the extra-small warehouse of the test
account, without its result cache.

| Postgres, pieces of 100,000 rows | Average | Slowest |
| --- | --- | --- |
| 20 million rows, integer key | 28 ms | 41 ms |
| 3 million rows, random UUID key | 76 ms | 131 ms |
| The integer table, never vacuumed | 94 ms | 219 ms |
| The UUID table, never vacuumed | 864 ms | 7.2 s |

The last line is why the size of a piece follows its time. Resting three
times as long as counting, a billion rows would take about 20 minutes with
integer keys and 50 with UUIDs (calculated, not measured).

| Snowflake, 50 million rows | Time |
| --- | --- |
| The plain count | 0.4 to 0.8 s |
| 100 ranges of a number | 1.4 to 1.5 s |
| 100 ranges of a UUID | 3.4 to 3.7 s |
| Cloning the table | 1.3 s |

**The count is exact under writes.** A prototype in Postgres alone counted a
table of 300,000 rows with a German-sorted text key in 185 pieces while 24
connections inserted, deleted and changed keys, with savepoints. A trigger
stood in for the topic. In three runs of about 600,000 changes, the expected
and the actual counts were equal to the row: 515,151, 502,537 and 507,984. On
the third run's data, one comparison per change gave the same result.

**Cost:** a daily count adds seconds to a warehouse that is awake anyway. A
destination without any change wakes it once a day for all of its tables, about
a minute, or half a credit a month (calculated).

## What the pipeline showed

On 31 December 2026, in the real pipeline on kind, with Postgres 14.24 and
18.6 as sources:

- **The transaction ID matches.** `source.txId` was the lower half of
  `pg_current_xact_id()` for all 10,800 rows, in plain transactions, with
  savepoints, nested ones and ones rolled back, and across the 4 billion
  mark, which both servers passed during the test. Widened with the
  snapshots around it, it is exact.
- **A change is in Kafka once the slot has confirmed it.** 4,000 rows,
  written among 200 other changes a second, were all before the topic's end
  by then, half of them while Kafka Connect was killed ten times. So the run
  waits for the slot, without a marker of its own. The wait was 0.3 s in the
  middle and 18 s at most after a kill.
- **A quiet database** confirms within 19 s, thanks to the sources'
  heartbeats.
- **Reading the topic** runs at about 40,000 changes of 1 KB a second, where
  the network is the limit: the sink's decoder is as fast as reading only the
  key, the operation and the transaction ID. The heap stayed under 90 MB. A
  table with 1,000 changes a second, counted for an hour, is read in a minute
  and a half (calculated). It was measured with 200,000 changes.
- **Partitions** are counted as one table. 20 million rows in 1,000
  partitions, in pieces of 100,000 rows:

| | Median | Slowest | In all |
| --- | --- | --- | --- |
| An ordinary table | 29 ms | 131 ms | 6.5 s |
| The partitions' column first in the key | 31 ms | 337 ms | 7.0 s |
| The partitions' column last in the key | 75 ms | 233 ms | 15.9 s |

  The last is more than twice as slow as an ordinary table, as each piece
  merges all partitions, but every piece stays far below its limits. Counting
  partition by partition would need bounds for each, for little.
- **Snowflake's count and position belong together:** 200 of 200 counts in
  one statement, while a transaction of 1,000 rows committed all the time.
- **Cloning** works as the destination's role for a table it made and for one
  handed over to it.

## Proof

- **Exact:** counts match under steady writes, with keys changed and rows
  deleted, for integer, UUID, text in another collation, and two-column keys,
  on Postgres 14 and 18.
- **Finds a loss:** a row deleted by hand in Snowflake, and one added, each
  show as a confirmed difference with the right number and range, the copy
  saved, and both alerts firing. A resync then ends them.
- **No false alarm:** checks repeated for an hour under load, while the sink,
  Kafka Connect and a broker are killed, never confirm a difference.
- **Partitions:** one dropped, detached, attached and truncated each give a
  known difference and no alert; a row deleted by hand afterwards alerts.
- **Row-level security** turned on after the copy gives "not checked", with
  the policy to add.
- **Load:** a check of 20 million rows keeps its pieces and its share of the
  time within the limits above, and holds no transaction open between them.
- **Browser:** each state on the page, "Check now", and a resync from a
  difference.

### What the proof showed

On kind with Postgres 17 and the Snowflake test account, on 31 December 2026
(`hack/snowflake-row-count-test.sh`):

- **No false alarm:** for an hour, four tables of 200,000 rows were checked
  under two writers, one holding each transaction open for 2 seconds, while
  the sink, Kafka Connect and the broker were killed 21 times in turn, half
  the time streaming and half in batches. 262 checks matched and 2 gave no
  result, as the sink was killed under them. No count differed, not even at
  first.
- **Finds a loss:** a row deleted and one added were each confirmed within a
  minute of asking, with the right range and a saved copy. Both alerts fired
  35 to 76 seconds after that, since the same second.
- **Partitions and policies** behaved as asked above.
- **Load:** 20 million rows, attached as a partition and so counted twice to
  confirm the difference, took 39 seconds in 475 pieces: half of them within
  18 ms, the slowest 51 ms, and Postgres busy for 7.9 seconds, a fifth of the
  time. The role's oldest transaction was seen 19 ms old. The sink held 93 MiB
  at most while the other tables' changes landed. Correcting a count by as
  many changes in the topic was not measured.

## Approaches

- **Counting in pieces over the primary key (chosen, for scale).** Every query
  stays short at any size. Needs the accounting per piece above.
- **One count of the whole table.** Simplest, but the query grows with the
  table, holds up Postgres' cleanup while it runs, and leaves the largest
  tables unchecked.
- **Counts and a fingerprint of all keys.** Also finds a missing row that an
  extra one hides. Costs hashing every key daily and the same text form of
  every key type on both sides. It can be added per piece later.

Two choices follow from what was found on the way:

- **Postgres first, Snowflake last.** The other order needs Snowflake to count
  every piece, and to sort keys as Postgres does.
- **In the sink, not the source controller,** which already reaches Postgres
  but serves every customer: its work would grow with all of their tables, and
  it would have to exchange counts with each sink.

## Constraints

- A table's replica identity can change after it was copied, which nothing
  notices (#316). Its deletes then lack the primary key, and this check finds
  the difference they make.
- No customer runs a destination in production, so nothing is migrated.
- One sink per customer, from the one provisioning template, within its 1 GiB.
- The privileges of the setup SQL do not grow, in Postgres or in Snowflake.
- Decisions go to docs/PROJECT_PLAN.md, and how it works to docs/snowflake.md.

## Left to the builder

Names of fields, metrics and packages beyond those given; how a piece's
boundary is written for keys of several columns; batch sizes for comparing
keys; how the ranges are cut from the pieces; the order of work after the
results above.
