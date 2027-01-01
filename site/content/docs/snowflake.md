# Snowflake destinations

A Snowflake destination keeps tables of a [Postgres source](postgres.md), or
topics of a [custom source](custom-sources.md), in your Snowflake account:
each lands as a warehouse table of its own, first with the rows already
there, then with every insert, update and delete merged into it, as they
arrive or at the pace you choose. You query them like any other Snowflake
table, without touching your production database. A custom source's topics
land as [A custom source's topics](#a-custom-sources-topics) says.

## What you need

- **A source:** a Postgres source that syncs the tables you want in
  Snowflake, or a custom source that writes the topics. A destination
  delivers one source's tables or topics; add one destination per source.
  A Postgres source's destination starts each table from the copy of its
  rows the source made when it began syncing it, which the source's topics keep for their retention, 7
  days unless you chose another. For a table synced for longer than that,
  the source copies the table again first, as a
  [resync](#resyncing-a-table) does.
- **A Snowflake account,** of any edition, on any cloud, and someone who can
  run SQL in it as `ACCOUNTADMIN` once, to let Changeport in.
- **A database** for the tables to land in. Changeport needs a schema of
  it, which the setup SQL creates if there is none. A schema of its own
  keeps Changeport's tables apart from yours.
- **A warehouse** to run the merges. Snowflake bills its time to your
  account; an extra-small warehouse of its own keeps that cost apart and
  is enough for most destinations (see [What it costs](#what-it-costs)).

## Adding a destination

Admins add a destination from **Destinations** in the console, or with
**Add a Snowflake destination** on a custom source's page. The wizard takes
five steps:

1. **Connect:** a name for the destination, its source, your account
   identifier (`ORGANIZATION-ACCOUNT`, as Snowsight shows it under your
   account's details, or the account's URL), and the database, schema and
   warehouse to use.
2. **Choose tables:** the source's tables to deliver, or a custom source's
   topics, each with the warehouse table it lands in, and how often they
   catch up.
3. **Run the setup SQL:** the SQL that lets Changeport in, which you run
   yourself (see [The setup SQL](#the-setup-sql)).
4. **Verify:** Changeport signs in as its user and checks the account, the
   role, the schema, the tables and the warehouse, each with what it found
   or what to do. Fix what fails and check again; Changeport also checks
   again by itself.
5. **Start:** once every check passes, the destination starts on its own.

A destination left half set up waits on its page, under **Finish setting
up**, until you come back to it.

## The setup SQL

Changeport never runs SQL that changes your account's security: you run
every statement, and can read it first. The console shows the setup SQL for
your destination. For a destination named `analytics`, landing in
`ANALYTICS.SHOP` and run by `CHANGEPORT_WH`, it reads:

```sql
CREATE ROLE IF NOT EXISTS "CHANGEPORT_ANALYTICS_K7M2P9";
GRANT ROLE "CHANGEPORT_ANALYTICS_K7M2P9" TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE "CHANGEPORT_WH" TO ROLE "CHANGEPORT_ANALYTICS_K7M2P9";
GRANT USAGE ON DATABASE "ANALYTICS" TO ROLE "CHANGEPORT_ANALYTICS_K7M2P9";
CREATE SCHEMA IF NOT EXISTS "ANALYTICS"."SHOP";
GRANT USAGE, CREATE TABLE ON SCHEMA "ANALYTICS"."SHOP" TO ROLE "CHANGEPORT_ANALYTICS_K7M2P9";
CREATE NETWORK POLICY IF NOT EXISTS "CHANGEPORT_ANALYTICS_K7M2P9" ALLOWED_IP_LIST = ('203.0.113.7');
ALTER NETWORK POLICY "CHANGEPORT_ANALYTICS_K7M2P9" SET ALLOWED_IP_LIST = ('203.0.113.7');
CREATE USER IF NOT EXISTS "CHANGEPORT_ANALYTICS_K7M2P9" TYPE = SERVICE;
ALTER USER "CHANGEPORT_ANALYTICS_K7M2P9" SET
  RSA_PUBLIC_KEY = '<the public key the console shows>'
  DEFAULT_ROLE = "CHANGEPORT_ANALYTICS_K7M2P9"
  DEFAULT_WAREHOUSE = "CHANGEPORT_WH"
  NETWORK_POLICY = "CHANGEPORT_ANALYTICS_K7M2P9";
GRANT ROLE "CHANGEPORT_ANALYTICS_K7M2P9" TO USER "CHANGEPORT_ANALYTICS_K7M2P9";
```

It makes:

- **A role** that may use the warehouse and the database, and create tables
  in the schema, and nothing else. It owns the tables it creates, which
  your administrators see, as `SYSADMIN` has the role.
- **A network policy** that lets Changeport's user sign in only from
  Changeport's addresses, which the console lists.
- **A service user** that signs in with a key rather than a password. The
  SQL holds the key's public half; its private half never leaves
  Changeport.

Its names end with an ID of the destination's own, so that a destination
made again under the same name never takes over an old one's user. Running
the SQL again is safe: it changes nothing but the key and the addresses.

## What lands in Snowflake

Each table lands as a warehouse table of the same name in the destination's
schema. A name Snowflake takes without quotes lands in upper case, as
Snowflake keeps such names: `public.orders` lands as `ORDERS`, so your
queries need no quotes. Any other name, such as `order-items`, lands
exactly as it is, and queries quote it: `"order-items"`. Columns are named
the same way. Two tables of the source that would land in the same
warehouse table, such as `public.users` and `auth.users`, cannot both go
to one destination.

Each warehouse table has the source table's primary key, and its columns
in Snowflake's types, chosen so that every value lands exactly: integers
as `NUMBER(38,0)`, `numeric(p,s)` as `NUMBER(p,s)`, `timestamptz` as
`TIMESTAMP_TZ`, `jsonb` as `VARIANT`, arrays as `ARRAY`, and so on. A
`numeric` without a precision lands as exact text, as it can hold more
digits than Snowflake's numbers; give the column a precision of 38 digits
or fewer to have it land as a number.

When the source table changes:

- **A column added** is added to the warehouse table. Rows that have not
  changed since hold null in it.
- **A `numeric` given more digits** at the same scale widens the warehouse
  column.
- **A column dropped** stays in the warehouse table, with the values it
  had; new rows hold null in it.
- **A change Snowflake cannot make in place,** such as a new primary key or
  a column changed to another type, stops the table, with what changed.
  See [When a table stops](#when-a-table-stops).

## Deletes and Changeport's columns

Changeport adds five columns to every warehouse table, each starting with
`_CHANGEPORT_`:

| Column                   | What it holds                                                           |
| ------------------------ | ----------------------------------------------------------------------- |
| `_CHANGEPORT_DELETED`    | `TRUE` once the row was deleted in Postgres                             |
| `_CHANGEPORT_OFFSET`     | where the row's latest change is in its partition, which orders changes |
| `_CHANGEPORT_CHANGED_AT` | when the row's latest change committed in Postgres, or was written      |
| `_CHANGEPORT_SYNCED_AT`  | when that change landed in Snowflake                                    |
| `_CHANGEPORT_PARTITION`  | the partition of its topic the row's latest change is in                |

Older tables gain `_CHANGEPORT_PARTITION` at their next change, with 0 in
every row: a Postgres source's topics have one partition. A statement that copies every column, such as
`INSERT INTO ... SELECT *` into a table of fixed columns, needs it too.

A deleted row is marked, not removed: it stays in the warehouse table with
`_CHANGEPORT_DELETED` set to `TRUE` and the values it had before the
delete, so that you can still count what was there. A truncate marks every
row of the table this way.

### Hiding deleted rows

A view of the rows Postgres has now, without Changeport's columns:

```sql
CREATE OR REPLACE VIEW ANALYTICS.SHOP.ORDERS_CURRENT AS
SELECT * EXCLUDE (_CHANGEPORT_DELETED, _CHANGEPORT_OFFSET, _CHANGEPORT_CHANGED_AT, _CHANGEPORT_SYNCED_AT, _CHANGEPORT_PARTITION)
FROM ANALYTICS.SHOP.ORDERS
WHERE NOT _CHANGEPORT_DELETED;
```

Snowflake fixes a view's columns when it creates it, so run the statement
again when the source table gains a column.

## How often tables catch up

You choose between two ways when you add the destination, and can switch on
its page at any time, without losing or repeating a change:

- **Streaming** lands changes as they arrive: in normal operation, a change
  is in Snowflake within a minute of its commit in Postgres. While nothing
  changes, nothing runs, and the warehouse suspends.
- **A pace,** from every 5 minutes to once a day: each catch-up merges every
  change a table's source made since the last one.

Choose streaming when people or programs act on the data as it changes, and
a pace when reports read it: every 15 minutes costs a fraction of streaming
(see [What it costs](#what-it-costs)).

**Streaming tables have no Time Travel.** Each merge replaces parts of a
table, and Snowflake would bill you for keeping every replaced part. So
Snowflake cannot undo a mistake made on a streaming table, such as a wrong
`UPDATE` or `DROP`; at a pace, tables keep a day. A
[resync](#resyncing-a-table) copies the table again from its source, without
the rows deleted there or messages Kafka no longer has. Don't build a stream
on a streaming table and leave it unread: Snowflake then keeps the replaced
parts for up to 14 days, and bills them.

Each change lands exactly once, even when a catch-up is cut short:
Changeport records how far each table has merged in Snowflake, in the same
transaction as the merge, and goes on from there.

The console shows, for each table, the rows merged, when its latest change
was made in Postgres, and whether it has every change of its source. That
is at most about a minute old:

- **Up to date:** it has everything.
- **About 240 changes waiting, oldest 4 minutes:** they are in Kafka and land
  with the next catch-up, whose time is below. At a pace of every 15 minutes,
  changes wait for up to about 15 minutes; streaming, for well under one.
- **Late:** changes wait for longer than the pace and a threshold you set. An
  [alert](alerts.md#a-destinations-table-is-behind) tells you too, and
  [one of its own](alerts.md#a-streaming-table-is-behind) for streaming, after
  a minute unless you set another.
- **Can't confirm:** the source has not read everything your database wrote,
  so changes may be missing that Changeport can't count yet. The source's
  page says since when; see
  [A source is behind its database](alerts.md#a-source-is-behind-its-database).
- **Can't tell right now:** a measurement is missing, as for up to a minute
  after the source starts to read again. If it stays, contact us.
- **Not caught up yet:** its first rows are still landing. If the source could
  not copy them, the source's page says why.

It counts what waits and does not compare the rows themselves.

The **Usage** page shows the rows your destinations delivered each day, and
the bytes of the changes they came from.

## What it costs

Snowflake bills the warehouse's time to your account: by the second while it runs, and at
least a minute each time it resumes, at 1 credit an hour for an
extra-small warehouse. For a destination of a few tables, on an
extra-small warehouse of its own that suspends a minute after its last
query, a catch-up takes about a minute, so how often tables catch up decides
the cost:

| How often tables catch up                    | Credits a month, about |
| -------------------------------------------- | ---------------------- |
| Streaming, 5 tables that change all the time | 900                    |
| Streaming, a change every 10 minutes         | 80                     |
| Every 5 minutes                              | 150                    |
| Every 15 minutes                             | 50                     |
| Every hour                                   | 13                     |
| Every 6 hours                                | 2                      |
| Once a day                                   | under 1                |

Streaming costs what your source's busy hours cost: while changes keep
coming, the warehouse stays awake, which is 730 credits a month around the
clock, and it suspends a minute after the last one. Each merge also uses a
little of Snowflake's
[cloud services](https://docs.snowflake.com/en/user-guide/cost-understanding-compute),
which Snowflake bills only past a tenth of your account's warehouse credits
of the day: each table that changes all the time adds about 50 credits a
month. We measured this with small changes; tables of many millions of rows
with changes all over them take longer to merge, and may need a larger
warehouse.

A warehouse you run for other work anyway costs only the seconds each
catch-up takes. The first copy of each table costs the time it takes,
once.

## Row counts

About once a day, Changeport counts each table of a Postgres source in your
database and in Snowflake, and compares the two. The destination's page shows
the last result, such as "1,204,311 rows in both". A table is counted for the
first time as soon as its first copy has landed, and again after every
resync. Admins can also choose **Check row counts now** in the table's menu,
which brings the table up to date first.

- **Writes meanwhile do not matter.** Changeport works out which changes each
  count had seen, so a busy table compares as exactly as a quiet one. Rows
  deleted in Postgres, which [stay marked](#deletes-and-changeports-columns)
  in Snowflake, do not count.
- **On your database** it reads the primary key in short queries, one table
  at a time, over one connection that rests most of the time. It uses the
  user and the access your source has already.
- **In Snowflake** it counts right after a catch-up, while the warehouse runs
  anyway. A destination without any changes wakes its warehouse for it once a
  day at most.
- **When the counts differ,** Changeport counts again to be sure, and then
  [alerts](alerts.md#a-destinations-row-counts-differ) you and us at the same
  time.
- **"Not checked"** always says why, such as a policy that hides rows from
  Changeport, and when the counts last matched. It is no match.

**What matching counts do not prove:** that every value is the same, or that
no row is missing while another is one too many.

**Partitions you drop, detach, attach or truncate** in Postgres send no
changes, so Snowflake keeps the rows of a dropped partition, and lacks those
of one attached with rows in it. The page then shows the difference with its
reason, without an alert, and the next checks expect exactly that difference.
Rows lost between the same two checks as such a change would be hidden in it.
A [resync](#resyncing-a-table) makes the table equal to Postgres again.

A custom source's topics have no database to compare with, and are not
counted.

## When a table stops

A table that cannot land stops, with why and what to do on the
destination's page, and an [alert](alerts.md#a-destinations-table-stopped)
tells you. The destination's other tables keep landing.

Some stops need a [resync](#resyncing-a-table), which admins start from
the table's message on the destination's page. Until then, such a table
keeps the rows it has.

- **Something in your account,** such as Changeport's key no longer
  signing in, the role missing a privilege, or a resource monitor
  suspending the warehouse, stops every table. Put it right, often by
  running the setup SQL again; each catch-up tries again, and the tables
  resume once it works.
- **A change the warehouse table cannot follow,** such as a column changed
  to another type, stops that table at the change, after every change
  before it has landed. It needs a resync.
- **A table whose changes are gone,** as when a destination stays paused
  for longer than its source's topics keep messages (7 days unless you
  chose another), stops too, and needs a resync.
- **A table the source stopped syncing** stops, and keeps its rows. Should
  the source sync it again, it missed the deletes made meanwhile, so it
  waits for a resync. A topic removed from its custom source stops the same
  way, and goes on once it joins the source again, unless something wrote
  to it while it was out: that is not the source's, so the table stops and
  waits for a resync, which lands only what was written since it joined
  again.
- **A message that breaks a custom source's rules** stops its topic's table
  at it. See [A message that breaks the rules](#a-message-that-breaks-the-rules).
- **A custom source's topic whose latest schemas cannot land,** such as a
  value schema that dropped a field of the key, stops its table, with
  nothing to skip. Register a version of the topic's value schema that can
  land, and the table goes on at its next catch-up.

## Resyncing a table

A resync makes a warehouse table equal to its source table's rows again.
Admins start one from a table's menu on the destination's page, or from
the message of a table that needs one. A custom source's topic resyncs as
[A custom source's topics](#a-custom-sources-topics) says. A Postgres
table's resync:

1. Has the source copy the table again, reading it in chunks without
   locking it or writing to your database, as it did the first time.
   Everything else that reads the table's topic, your other destinations
   among them, gets its rows again.
2. Catches a fresh copy up beside the warehouse table, which keeps its rows
   and keeps merging changes meanwhile, so it stays readable and current.
3. Replaces the warehouse table's rows with the copy's in one step, once
   the copy has every change. The table itself stays, with its grants,
   policies, tags and comments; queries see the old rows until the moment
   the new ones are there.

Afterwards, rows deleted before the resync are no longer kept as deleted
rows, and a column whose type changed has its new type. Columns you added
to the warehouse table keep their values. The page shows how many rows the
source has copied while it copies, and when the resync was done.

- **What it costs:** the copy runs on the destination's warehouse, as the
  first copy did, and the source reads the table once more.
- **Starting over:** resyncing a table again while a resync runs starts it
  over.
- **When it fails,** as when the source cannot copy the table, the page
  says why, and the warehouse table keeps the rows it had.
- **Policies:** a resync fails before it changes the table if a row access
  or projection policy is set on it, or a masking policy on a column whose
  values it keeps from the warehouse table, such as one you added or whose
  type changed. Unset the policy, resync, and set it again.

## A custom source's topics

A destination of a custom source lands each topic you pick in a warehouse
table named after it, dots and dashes as underscores: `orders.v2` lands as
`ORDERS_V2`. Its programs write keyed Avro messages, as
[Custom sources](custom-sources.md) shows:

- **The key** is an Avro record, whose fields are fields of the value too:
  rows merge by them, as by a primary key.
- **A value** is the whole row as it is now, and lands as an insert or an
  update. Each value is read by the topic's latest value schema, so a field
  that an older program's schema lacks holds its default, as any Avro
  consumer of the topic reads it.
- **A tombstone,** a message with a key and no value, deletes the row its
  key names, marked as [deleted](#deletes-and-changeports-columns). A
  tombstone before the topic has a value schema changes nothing.
- **When a row changed,** in `_CHANGEPORT_CHANGED_AT` and on the
  destination's page, is when its latest message was written.

A topic's table starts where the topic joined its custom source, in each
partition, or at the topic's oldest message if that is later: what was
written before the topic joined is not the source's, and does not land.
The wizard says so when you pick topics.

While a destination lands a topic, it keeps its partitions: the console
refuses to add any, and so does Kafka for your own user, as more partitions
would send a key's messages to another partition and out of order.

### A message that breaks the rules

Kafka cannot check what a program writes, so a topic may get a message
Changeport cannot land: one that is not Avro, has no key, has a key that is
not a record of the value's fields, or carries a schema that is not the
topic's own, such as another topic's. Nothing is skipped without you
knowing:

- **The table stops at the message,** after every message before it has
  landed. The destination's page names its partition and offset and says
  what is wrong, and so does the custom source's page.
- **Fix what wrote it,** usually the source's own program, so that the
  next message lands.
- **Skip the message:** an admin can choose **Skip this message** on the
  destination's page. The table resumes from the next message, and every
  later read of the topic skips it, a resync's included. Each skip is
  recorded in your organization's audit log. A destination keeps up to
  1,000 skips.

A resync's copy reads the topic too, so it may come to such a message:
it waits there, and the destination's page offers the same skip, after
which the copy goes on.

### Resyncing a topic

A custom source cannot copy its topics again, so a topic's resync reads the
topic again, beside the warehouse table, from where the topic joined its
source, or from its oldest message if that is later, and then replaces the
warehouse table's rows with what it read, in one step, as a Postgres
table's does. The topic keeps messages for its retention, which the resync
dialog shows: a row whose last message is older than that is gone after
the resync, deleted rows among them.

## Pausing and deleting

A paused destination stops resuming your warehouse. It catches up when it
resumes, for as long as its source's topics still hold the changes.

Deleting a destination stops its tables and deletes its key. Its warehouse
tables stay, with their rows. The console then shows the SQL that removes
its user, network policy and role, and the tables that kept its place,
from your account; copy it then, as the console cannot show it again.
