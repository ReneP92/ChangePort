# Postgres sources

A Postgres source streams the tables you pick from your database into
topics, one per table: first the rows already there, then every insert,
update and delete as it happens. This is change data capture, and it needs
no changes to your application.

![Your database's tables, orders and customers, send every change through the database's log to a Postgres source in Changeport, which writes each table's changes into a topic of its own: shop.public.orders and shop.public.customers.](images/postgres-source.svg)

## What you need

- **PostgreSQL 14 or newer**, with logical replication on
  (`wal_level = logical`). Managed databases call it something else; the
  console says what, for your provider.
- **A limit on how much change history a source may hold back**
  (`max_slot_wal_keep_size`), such as 50 GB. Without it, a source that stops
  reading can fill your database's disk. The console warns when it is not
  set.
- **A free replication slot and WAL sender** for each source
  (`max_replication_slots`, `max_wal_senders`).
- **Your database reachable over TLS** from Changeport's fixed addresses,
  which the console lists, so that you can allow just those in.
- **Tables with a primary key** of integer, numeric, text, varchar, char,
  uuid or date columns, none of them generated. Changeport copies a table in
  chunks by its key, and keys messages by it. The console lists other
  tables, with why they can't be picked.
- **A replica identity that includes the primary key,** on those tables and
  their partitions. It decides what your database publishes about a deleted
  row. The default almost always does; for a table where it doesn't, the
  console shows the SQL to run. Don't change it while a source streams the
  table.

The console knows the steps for Amazon RDS and Aurora, Google Cloud SQL,
Azure Database for PostgreSQL, Supabase, Neon and plain PostgreSQL.

## Adding a source

Admins add a source from **Sources** in the console. The wizard takes six
steps:

1. **Connect:** your database's host, port and name, and how to check its
   certificate. Changeport checks it can reach it.
2. **The role:** the SQL that creates the role Changeport logs in as. It
   may replicate and nothing else, with a password the console chose and
   shows only here. You run the SQL yourself.
3. **Tables:** the tables to stream, each with the topic it goes to.
4. **Grant and publish:** the SQL that lets the role read those tables and
   publishes them for replication. You run it as the tables' owner.
5. **Verify:** every check, each with what it found or what to do.
6. **Start.**

If a table has row-level security, the SQL in step 4 also adds a policy
that lets Changeport's role read every row. It changes nothing for your
other roles. Without it, the rows your policies hide would be missing from
the table's copy, so Changeport doesn't copy such a table until its role
sees every row.

Changeport never runs SQL that changes your database: you run every
statement, and can read it first. It copies tables with read-only queries,
without locks, and without holding a transaction open long enough to hold
back vacuum.

## What arrives in Kafka

Each table gets the topic `<source>.<schema>.<table>`, such as
`shop.public.orders`. Each message is one row's change, keyed by the row's
primary key, so a row's changes stay in order.

Messages are Avro. Their schemas are in your schema registry, at the
address the console shows, which takes the same user name and password as
your cluster. Point your Avro deserializer's `schema.registry.url` at it.
[Reading your sources' topics](reading-sources.md) says what a message
holds, with examples in four languages.

A source's topics keep its retention, 7 days unless you chose another when
adding it. While the source keeps them, they are its own: you and your
applications read them, but can't write to them, change their settings or
delete them, in the console or with Kafka's own tools.

Each change arrives exactly once. The connector writes each batch of
changes together with its position in your database's log, in one
transaction, so a restart neither repeats a change nor skips one. Read the
source's topics with `isolation.level=read_committed`, as the
[connection guide](connecting.md#delivery-guarantees) says, so that you
never see a batch that was aborted and written again.

Copying a table's existing rows is the one exception: a copied row may
arrive twice. Consumers that upsert by key
see each row once. See [How a table is copied](#how-a-table-is-copied) and
[Delivery guarantees](delivery-guarantees.md#postgres-sources).

### Numbers that can't be stored

Postgres's `numeric` can hold `NaN`, `Infinity` and `-Infinity`. Decimals in
Kafka can't, so Changeport leaves these out and keeps everything else
syncing:

- **In an ordinary column,** the value arrives as null, never as the column's
  default. If the column doesn't allow null or has a default, it becomes one
  that allows null and has none in the topic's schema, which the source's page
  shows as a [change to the table](#what-a-change-does-to-the-apps-that-read-it).
  In an array, only that element is null.
- **In the primary key,** the whole row is left out, as nothing tells it apart
  without its key. A row whose key changes to such a number arrives as
  deleted, and arrives again once its key is an ordinary number.
  [Row counts](snowflake.md#row-counts) leave these rows out too.

The source's page names each table and column this happened to in the last 7
days, and [an alert](alerts.md#a-source-has-numbers-that-cant-be-stored) tells
you. To clear them up, set the values to null or an ordinary number in your
database: `WHERE total IN ('NaN', 'Infinity', '-Infinity')` finds them, and a
constraint `CHECK (total NOT IN ('NaN', 'Infinity', '-Infinity'))` keeps new
ones out.

Columns of type `real` and `double precision` hold these values in Kafka too,
so they arrive as they are.

## How a table is copied

A source copies a table's existing rows while it keeps streaming the
changes of all its tables, and nothing in your database is locked or
written. It takes the table in chunks of 1,024 rows, in the order of its
primary key, and goes on reading your database's log in between:

1. It notes which transactions have committed, then reads the next chunk
   with a read-only query, and holds the rows back.
2. It keeps streaming changes from the log. When a change that the chunk
   did not see touches one of the chunk's rows, it drops that row from the
   chunk: the change is newer.
3. Once the log has passed every transaction that was still open when it
   read the chunk, it sends the chunk's remaining rows, then reads the
   next one.

![Over time, a chunk of rows 1 to 1,024 is read at step 1 and held back until step 3. Meanwhile, changes from the log, to rows 2,417, 42 and 1,503, go straight on to the topic. The change to row 42 drops row 42 from the chunk. At step 3, the chunk's other 1,023 rows go to the topic, and a later change to row 9 follows them.](images/table-copy.svg "One chunk of a table's copy, while the log streams on")

So a copied row never arrives after a newer change to the same row, and a
row's messages stay in order. A chunk may be read again while
transactions commit, which is why a copied row can arrive twice. Changes
wait while a chunk is read, so they arrive a little later while a table
is copied.

The source's page shows how far each table's copy is: waiting, starting,
the rows copied of about how many the table has, how many it copied, or
that it failed, and why. A table added later is copied on its own; the
others are not copied again.

## Adding and removing tables

Add tables from the source's page: the console shows the SQL that grants
and publishes them, and copies their rows once it has run, as
[above](#how-a-table-is-copied). A removed table
stops streaming, and its topic stays, as an ordinary topic.

## Changing a table's columns

When you change a table with `ALTER TABLE`, the source follows: the first
row change after it carries a new version of the table's schema, in your
schema registry. Changeport never blocks a change, as that would stop the
whole source. It tells you instead what the change does to the apps that
read the table's topic.

### What a change does to the apps that read it

Apps read Avro in one of two ways, and a change makes messages fail to
decode, or decode to wrong values, only in the second:

- **With each message's own schema,** which the deserializer fetches from
  the registry by the ID in the message, as Confluent's deserializers do
  by default. Every message decodes, but your code sees the new shape: a
  column's new type, or a renamed column under its new name.
- **With a fixed schema,** such as classes generated from the table's
  schema, or a reader schema you set. Avro fits each message into that
  schema, and that is where the changes below fail or, worse, read wrong
  values without an error.

| `ALTER TABLE`                                    | An app on the previous schema, reading new messages | An app on the new schema, reading older ones | The console shows it |
| ------------------------------------------------ | --------------------------------------------------- | -------------------------------------------- | -------------------- |
| Add a column that allows null, or has a default  | Reads them                                          | Reads them                                   | Under Changes        |
| Drop a column that allows null, or has a default | Reads them                                          | Reads them                                   | Under Changes        |
| Give a `numeric` more digits, at the same scale  | Reads them                                          | Reads them                                   | Under Changes        |
| Make a `varchar` longer                          | No new schema                                       | No new schema                                | Not at all           |
| `DROP NOT NULL`                                  | Fails on the first null                             | Reads them                                   | As caution           |
| `SET NOT NULL`                                   | Reads them                                          | Fails on an older null                       | As caution           |
| `integer` to `bigint`                            | Fails                                               | Reads them                                   | As breaking          |
| Drop a `NOT NULL` column without a default       | Fails                                               | Reads them                                   | As breaking          |
| `bigint` to `text`                               | Fails                                               | Fails                                        | As dangerous         |
| Rename a column                                  | Reads the column as null                            | Reads the column as null                     | As dangerous         |
| Add a column to the primary key                  | Reads them                                          | Fails on the key                             | As dangerous         |
| Change the scale of a `numeric`, such as 2 to 4  | Can read 6.50 as 650.00, without an error           | Can read 6.50 as 0.0650, without an error    | As dangerous         |

We measured these rows with a source and an app reading its topic. The last
depends on the Avro library: Java, with classes generated from the table's
schema and Confluent's deserializer, and hamba/avro in Go read with the
fixed schema's scale and get those values, while fastavro in Python reads
with the message's own and gets them right. Assume yours misreads. Some
more changes are dangerous:

- **Other changes of a column's type,** such as `numeric` to `text`, fail,
  or decode to wrong values without an error.
- **A `timestamp` or `time` column's precision** changed between
  milliseconds and microseconds: an app on the other schema reads another
  time without an error, or fails.
- **A primary key whose columns are replaced** fails on the key both ways.
  Any new primary key moves each row's changes to a new key, so apps that
  follow rows by key see a row under both, and a compacted topic keeps
  both.

### How Changeport tells you

- **Every change** shows under Changes on the topic's page, and on the page
  of each consumer group that reads it.
- **Changes that can hurt your apps,** caution and worse, show on the
  source's page under their table, with the consumer groups that read its
  topic.
- **Breaking and dangerous changes** raise an alert, which admins can turn
  off. See [A table's change can break
  consumers](alerts.md#a-tables-change-can-break-consumers).
- **Once the apps handle a change,** an admin acknowledges it on the
  source's page. The alert resolves once the source has no breaking or
  dangerous change left to acknowledge.

A change shows within about two minutes of the first row change after it.
The source reads the table's columns when it handles a row change, so
changes show as one when no row change comes between them, or when the
source handles that row only after the later change, as when it is behind.

### Making a change safely

- **Add, don't change.** To change a column's type or scale, or rename it,
  add a new column that allows null, fill it, and keep it filled as rows
  change, by writing both columns or with a trigger. Move your apps to it,
  then drop the old column. If it doesn't allow null and has no default,
  run `DROP NOT NULL` on it first, and drop it once your apps read with
  that schema or a later one.
- **Never change the scale of a `numeric` in place.** Apps on either schema
  can read the other's values wrong, without an error.
- **Before `DROP NOT NULL`,** make sure your apps handle a null in the
  column.
- **Change a primary key only with your apps' owners,** as each row's
  changes go under a new key from then on, and in one `ALTER TABLE`, such
  as `ALTER TABLE orders DROP CONSTRAINT orders_pkey, ADD PRIMARY KEY (id,
region)`: between two, your database refuses the table's updates and
  deletes.
- **Don't drop a table's primary key.** The source's publication publishes
  updates and deletes, which a table needs a replica identity for, so,
  unless it is `FULL` or another unique index, your database then refuses
  the table's updates and deletes.
- **Decode with each message's own schema,** as Confluent's deserializers
  do, so that a message always decodes. A table's schema refers to others,
  such as its rows', by registry references, which those deserializers
  follow; other Avro libraries need them given.

Your [Snowflake destinations](snowflake.md#what-lands-in-snowflake) add new
columns, widen a `numeric` given more digits, and keep a dropped column with
the values it had. A change they can't make in place, such as another type
or a new primary key, stops the table, with what changed.

## Keeping your database safe

Your database keeps the change history (write-ahead log, WAL) that a source
has not read yet, on its own disk. A source that stops reading makes it
grow. The console shows how much each source holds back, and alerts you:

- **Pausing a source** keeps its place: it catches up from where it
  stopped when it runs again. Meanwhile your database keeps every change,
  so don't pause for long. After a day, an alert says so.
- **A source that falls behind**, **holds back a lot of history**, **nears
  your limit** or **stops reading** gets an alert, as does **a database
  Changeport can't reach**. Admins choose when the first three fire, on the
  console's Alerts page. See [Alerts](alerts.md#postgres-sources).
- **The limit you set** (`max_slot_wal_keep_size`) protects your disk:
  past it, your database drops the source's slot rather than fill up. The
  source then fails and says why, and needs a new copy of its tables to
  start again. Changeport's support sets that up with you.

Neon removes replication slots that are unused for about 40 hours, so a
source paused that long loses its slot in the same way.

## Deleting a source

Deleting a source takes its name typed. Changeport drops its replication
slot, so that your database stops keeping history for it, and the console
shows the SQL that removes the role and the publication. The source's
topics stay. If Changeport can't reach your database to drop the slot,
the console shows the SQL to drop it yourself.
