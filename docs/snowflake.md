# Snowflake destination

A customer connects their Snowflake account in the console and picks tables
of one of their Postgres sources ([cdc.md](cdc.md)), or topics of one of
their custom sources ([custom-sources.md](custom-sources.md); see
[Custom sources' topics](#custom-sources-topics)). Each table then lands in
a Snowflake table of its own, merged by primary key, so that the warehouse
table holds what the source table holds: every insert, update and delete,
exactly once. This is the destination half of change data capture; the
source half writes each table's changes into a topic, and the destination
reads those topics.

It is tracked in the
[Snowflake destination milestone](https://linear.app/personal-rp501/project/changeport-a238aca671f4),
pulled forward from Phase 9 for the first CDC pair, Postgres to Snowflake.
This document is the design; the decisions behind it are in
[PROJECT_PLAN.md](PROJECT_PLAN.md).

## What the customer does

1. **Pick a source and its tables:** on a source's page, adds a Snowflake
   destination, and picks which of the source's tables to deliver.
2. **Connect:** enters the account identifier
   (`<organization>-<account>`), and the database, schema and warehouse to
   use. The console suggests a new schema named after the source and a
   warehouse of Changeport's own, and shows what each choice costs (see
   [Cost](#cost)).
3. **Run our SQL:** an account admin runs the SQL the console shows. It
   creates a role and a service user for the destination, with the public
   half of a key pair Changeport generated and no password; lets the role
   use the warehouse and the database and create tables in the schema, and
   nothing else; and gives the user a network
   policy of its own that allows only Changeport's outbound IP addresses. A
   user's network policy takes the place of the account's for that user, so
   the account's, if it has one, stays as it is.
4. **Choose how often:** picks streaming, which lands changes as they arrive,
   or how often the tables catch up, from every five minutes to once a day,
   with the credits each choice uses a month.
5. **Verify and start:** the console checks everything below, then starts.
   Each table's rows arrive first, then every change, as they arrive or at
   the chosen pace.

The warehouse tables are the customer's: Changeport creates them, adds
columns as the source's tables gain them, and merges into them, but never
drops them. A destination that is deleted leaves them in place.

## Requirements on the customer's account

- Any Snowflake edition, cloud and region.
- A user with `ACCOUNTADMIN` to run the setup SQL once.
- A warehouse the role may use. Changeport's suggestion is one of its own,
  extra small, suspended after a minute without queries, so that its credits
  are plainly Changeport's.
- Network policies, which every edition has.

## How it runs

### The sink

- **One sink per customer:** a Deployment, `changeport-sink`, of one replica,
  on the customer's dedicated nodes, rendered from the template like the
  Kafka Connect worker. It exists only while the customer has a
  destination, and serves all of the customer's destinations and tables,
  each destination as a Snowflake user of its own, which nothing else signs
  in as but the destination's checks.
  - One replica, replaced rather than rolled, so that two sinks seldom catch
    one table up at once. When they do, as when a node cut off from the
    cluster still runs its sink, the warehouse ends the same: the tests run
    two at once.
  - It reads the destinations from the Kubernetes API every 15 seconds, and
    runs an engine for each that has passed its checks and is running, not
    stopped, refused or waiting for its source. Each catch-up takes the
    destination as it is then, its tables and whether its source is
    copying their rows, so that the sink restarts for neither.
  - Each destination's tables catch up one after another, and at most two
    tables of all destinations at once, each holding a batch, which takes
    several times its 64 MiB while it loads. That bounds its memory, 1 GiB,
    however many destinations it runs.
  - Our own engine in Go (`cmd/sink`), not Snowflake's Kafka connector. The
    connector lands raw rows in a table and cannot record the offsets it
    consumed in the transaction that merges them, so exactly-once results
    would need a second engine anyway.
- **Reading:** as the mTLS user `changeport-sink`, which may read the topics
  of the source tables its destinations deliver, and use the consumer groups
  `changeport.sink.<destination>`, and nothing else.
  - `read_committed`, as the source writes each poll in a transaction, to
    the end of what the source committed (the last stable offset), with the
    transactions' markers, which take offsets too.
  - It decodes each change through the customer's schema registry, with the
    registry client the console's topic tail uses (`internal/tail`).
- **Catching up:** at the destination's pace, the sink reads each of its
  tables' topics, every partition, from the table's offset in it to the
  partition's end, in batches of up
  to about 100,000 changes, and merges each batch; all of the destination's
  tables catch up together, so the warehouse wakes once for them. Nothing is
  kept between catch-ups. For each batch:
  1. The sink folds each key's changes into one row: the latest change, with
     any unchanged large value taken from an earlier change of the batch
     (see below). The batch goes into a temporary table: with bound arrays
     while it has fewer values (rows times columns) than gosnowflake's
     threshold for binding through a stage of its own
     (`CLIENT_STAGE_ARRAY_BINDING_THRESHOLD`, 65,280 by default), and from it
     on as files
     the sink writes, PUT on a temporary stage and COPYed, which the spike
     found faster than the driver's own stage at 100,000 rows. The sink
     compresses each file as it writes it, to about 8 MiB, and uploads one
     after the other, as the driver holds several copies of a file while it
     uploads it: catching up with 2 million rows of text that hardly
     compresses held 746 MiB with a file a batch, and 445 MiB so (CHA-141).
  2. Any change to the warehouse table's columns comes first, on its own,
     as Snowflake commits DDL at once (see [Changing tables](#changing-tables)).
  3. One request, one transaction, MERGEs the batch into the warehouse table
     and records each partition's next offset in the offsets table, the
     offset of its first record after the batch, change or marker, so that
     a topic ending in a transaction's marker is not read again:
     `BEGIN; UPDATE <offsets> ... ; MERGE ...; MERGE INTO <offsets> ...; COMMIT;`,
     where `<offsets>` is the warehouse table's offsets table,
     `_CHANGEPORT_OFFSETS_<NAME>_<ID>_<KEY>`, and the first UPDATE takes the
     lock (see below). `<KEY>` is the first 12 hex digits of the SHA-256 of
     the warehouse table's name (`snowflake.TableKey`), which may be too long
     to append; the offsets table's comment names it.
     Each warehouse table has an offsets table of its own, so that the merges
     of different tables run side by side (CHA-141 measured it). It has a row
     per partition, with the topic's ID: a topic deleted and made
     again under the same name, as when the customer deletes a table's
     topic, starts again at offset 0, so a new ID stops the table for a resync
     rather than comparing its offsets with the old topic's. Each transaction
     writes every partition's row, and a catch-up's last moves each to the
     end it read to, so a partition with no new changes, or only markers,
     moves to its end too, and its retention dropping everything it held
     stops nothing. A partition read to its end is fetched no more, so that
     one that gives no records fails the read after the poll's timeout
     however busy the others are. The next offsets only ever grow, so
     that a sink thought dead but still running cannot move them back.
  4. Once it commits, the sink commits the same offsets to its consumer
     group, as a copy, so that the agent's lag and the alerts see how far
     behind the destination is.
- **Streaming** (CHA-141, `spec.mode: Streaming`; `internal/sink/stream.go`,
  `schedule.go`, `streaming.go`): the same batches, started by the changes
  rather than by the clock, so that a change is in Snowflake within a minute
  of its commit.
  - Every second the sink asks Kafka once where all of the destination's
    partitions end, and starts each table that has something new. Nothing
    new, and it sends Snowflake nothing, so the warehouse suspends.
  - A table starts at most every 15 seconds, gathering what arrives
    meanwhile; one that was quiet starts at once. Shorter would land changes
    sooner and cost more: the design's measurements are in
    [its spec](superpowers/specs/2026-12-27-streaming-destinations-design.md#what-it-measured).
  - At most 8 tables of the destination are under way at once, the one that
    has waited the longest first. Each has an offsets table of its own, so
    their merges do not wait for each other.
  - A table that fails is tried again after 5 seconds, then twice as long
    each time up to a minute; one that stopped, every 5 minutes, and at once
    when its request changes or an admin has the destination checked. The
    others go on.
  - The changes of all streaming tables share 128 MiB
    (`DefaultStreamingBytes`): a batch holds 8 MiB of them, and one of a table
    far behind up to 64 MiB while that much is free. A table gives its part
    back after each batch and waits its turn, so that one with hours to catch
    up holds up the others for a batch at most.
  - What a table has reached is copied to its consumer group and the
    metrics as it lands; the destination's status is written every 15 seconds
    at most, for all of its tables at once, and at once for a stop or another
    change of state.
- **Small batches need no table of their own:** one of up to 256 KiB, in
  either mode, goes inside the MERGE as one bound JSON text, read with
  `FLATTEN(PARSE_JSON(?))`, which leaves out the temporary table and its load:
  about a quarter of the statements' overhead (measured: 499 to 377
  millionths of a credit a merge).
- **Exactly once:**
  - The MERGE keeps each key's latest change in the batch, by its offset,
    and applies it only if the row holds an older one. A batch applied twice
    changes nothing, and writes nothing.
  - The offsets the sink resumes from are those in Snowflake, recorded in
    the transaction that merged the batch, never Kafka's: a batch is
    committed with its offsets or not at all.
  - The whole transaction is one request, which Snowflake finishes even if
    the sink dies while it runs: the spike killed a sink midway, and found
    the batch and its offsets committed together seconds later.
  - Snowflake enforces no primary key, and a MERGE reads its table as the
    statement began, though it may then wait for another transaction's
    lock: two sinks merging one batch at once both inserted its rows, which
    the tests found. So each transaction first updates the offsets table's
    lock row (the one without a table, `TABLE_NAME = ''`), which locks that
    table until the transaction ends; the second sink waits there, and its
    MERGE begins once the first's has committed, and finds its rows. An
    INSERT takes no such lock, so the sink adds the lock row before any
    transaction.
  - The sink creates a table's offsets table and lock row, sets its Time
    Travel and reads the columns it added once, and again after a catch-up
    of the table failed (`Session.prepare`).
  - A statement that fails leaves its transaction open in the session,
    holding its locks, so the sink rolls back after any failure.
  - On start, the sink aborts the open transactions of each destination
    user's other sessions (`SHOW TRANSACTIONS`, `SYSTEM$ABORT_TRANSACTION`),
    which a killed sink can leave behind: their locks would make every MERGE
    of the table wait, for 12 hours by default. The checks, the only other
    sessions of the user, open no transactions. A statement waits at most
    five minutes for a lock (`LOCK_TIMEOUT`), so that a lock left behind
    fails a batch, which is tried again, rather than stalling the table.
  - **Behind retention:** were a table's next offset in a partition older
    than the partition's first, as after a destination is paused for longer than the source's
    retention, the changes between are gone: the table stops with the
    reason, and the console offers to resync it. So does the source's
    recovery from a lost replication slot, which copies every table again
    (cdc.md).
- **Transient tables:** every table the sink creates is transient, without
  Fail-safe, whose 7 days of every merge's replaced data Snowflake would
  bill; a resync makes a table anew from its source. In batch a warehouse
  table keeps 1 day of Time Travel, and while streaming none, for the same
  reason. The sink sets it as the mode changes, but in batch never lowers a
  longer one the customer set. A table taken over from an earlier
  destination, or made before CHA-141, stays permanent. The offsets tables
  and a resync's copies never keep any.
- **Partitions:** a Postgres source's topics have one partition; a custom
  source's may have several ([custom-sources.md](custom-sources.md#landing-in-snowflake)).
  A key's changes stay in order because every writer sends a key to the same
  partition, which orders its messages:
  - A table's position is one row of the offsets table per partition, as
    many as the topic had when the table started, all written in the merge's
    transaction. A batch may hold changes of several partitions. A change
    the sink cannot land stops the table after the batch's changes before
    it, each partition resuming at its first change not landed.
  - The warehouse row records its partition in `_CHANGEPORT_PARTITION`, and
    the MERGE compares offsets, which only order changes of one partition.
  - **A key moved to another partition** stops the table, after the changes
    before it land, naming the change's partition and offset and the
    partitioner (Java's clients and franz-go hash
    keys with murmur2; librdkafka's do with `partitioner: murmur2_random`).
    Within a batch, the fold finds it. Against the warehouse table, the
    merge's request counts the batch's keys held from another partition
    into `$MOVED` (`IS DISTINCT FROM`, so a null counts) after the lock,
    and its MERGE and positions do nothing unless it is 0; the sink then
    lands the batch's changes before the moved key's first and stops. A
    topic of one partition skips the count, as no key can move there.
  - **A changed partition count** stops the table, asking for a resync:
    added partitions send keys elsewhere. A resync's copy whose topic's
    count changes fails its attempt.
  - **A truncate** in a topic of several partitions stops the table: it has
    no key, so nothing orders it against the other partitions' changes.
  - **Schema versions:** one partition may be read past a new version of
    the topic's schemas while another still holds the one before. Of such a
    topic, a batch lacking a column marks it dropped no more than one
    having it adds it again; the rows keep their values in it. Until every
    partition is past the new version, batches end where the version
    changes, so they are smaller and merge more often.
  - Existing tables gain `_CHANGEPORT_PARTITION NUMBER(10,0) NOT NULL
    DEFAULT 0` before their next batch, or before a resync replaces them,
    and their rows are partition 0's, the one partition of a Postgres topic.
    The default also keeps a sink of an earlier version inserting.
    Snowflake refuses `ADD COLUMN IF NOT EXISTS` of a column the table has,
    so the sink looks first.
- **Deletes:** a deleted row stays in the warehouse table, marked with
  `_CHANGEPORT_DELETED = TRUE`, with its last values: a delete carries only
  the row's key, as Postgres logs only that of a deleted row unless the
  table's replica identity is `FULL`. A change
  older than the delete, such as a snapshot row read again, then cannot bring
  the row back. The docs show the view that hides deleted rows. The
  tombstone after each delete, for Kafka's compaction, is skipped. The
  warehouse's columns are nullable but for the key, whatever Postgres's
  constraints.
- **Truncates:** the source writes them: its publication publishes them,
  which the source's checks require (a source made before says to run
  `ALTER PUBLICATION ... SET (publish = 'insert, update, delete, truncate')`),
  and Debezium does not skip them (`skipped.operations: none`). The sink
  merges the changes before a truncate, then in one transaction marks every
  row of the table that holds an older change deleted, with its last values,
  and records the truncate's offset with the table's position. A MERGE
  leaves out any change older than the table's latest truncate, so that a
  second sink still merging older batches can bring back no row, not even
  one the table never had.
- **Unchanged large values:** Postgres keeps a large value (above about
  2 kB, such as a long text, JSON document or array) out of line, and an
  update that leaves it alone does not send it. The change names such
  columns in a header, `__debezium.unavailable.after`, from our patch of
  Debezium ([cdc.md](cdc.md#large-values-that-postgres-does-not-send)).
  The sink goes by the header alone, as what stands for the value in the row
  may be a null or an empty value. Folding a key's changes, the sink takes
  such a column's value from the batch's latest change that has
  it, such as the insert before the update, and records the columns no
  change of the batch has in a column of the batch table; the MERGE keeps
  those columns' warehouse values:
  `NOTES = IFF(ARRAY_CONTAINS('NOTES'::VARIANT, S._UNCHANGED), T.NOTES, S.NOTES)`.
  Were the row in neither, the column would be null until its value next
  changes, as it is after an update that changes the row's primary key
  ([cdc.md](cdc.md#large-values-that-postgres-does-not-send)). Otherwise a
  copy and the changes during it have every row's values between them, which
  took the patch: Debezium dropped a copied row when an update of the same row
  arrived, and with it the large values the update lacks. Tables need no `REPLICA IDENTITY FULL`.
- **Columns Changeport adds** to every table:
  - `_CHANGEPORT_DELETED`: whether the source deleted the row;
  - `_CHANGEPORT_OFFSET`: the position of the row's latest change in its
    partition, which orders changes;
  - `_CHANGEPORT_PARTITION`: the partition of its topic the change is in;
  - `_CHANGEPORT_CHANGED_AT`: when the change committed in Postgres;
  - `_CHANGEPORT_SYNCED_AT`: when it landed in Snowflake.
- **Starting a table:** a source's topics keep its retention, 7 days by
  default, so a destination added later may find its tables' first rows
  gone. A new table starts from each partition's first offset when the
  topic still holds everything the source wrote, and otherwise starts in place:
  the source copies the table again, and the table starts where the topic
  ended then (see Resyncing a table). Snapshot rows arrive at least once;
  merging by key, the warehouse sees each once.
- **Creating a table:** the sink creates each warehouse table on the
  table's first change, from the change's schema, with the type mapping
  below and the columns Changeport adds; its primary key is the source's.
  Its columns are named after the schema's fields, which are Postgres's
  columns as Debezium makes them Avro names (`field.name.adjustment.mode:
  avro`), in `snowflake.WarehouseName`'s way. A batch holds changes of one
  schema; a change of the table's columns starts a new batch, which the
  warehouse table takes first (see [Changing tables](#changing-tables)).
- **Failures:**
  - Transient ones, of the network, Kafka, the registry or Snowflake
    itself, are tried again after a second, then four, then at the next
    catch-up.
  - Those that need the customer, such as Changeport's key no longer
    signing in, the role missing a privilege, or a resource monitor
    suspending the warehouse, stop the table, with what to do in its
    status (`snowflake.Classify`). Each catch-up tries again, and the table
    resumes once it works.
  - A change that cannot land, such as one that is not Debezium's, or of a
    value Snowflake does not hold, or of a table without a primary key,
    stops the table at it: the changes before it land first, so that the
    table resumes from it once a resync or a fix lets it.
- **What it may reach** (the template's NetworkPolicy): DNS, the brokers'
  internal listener, the schema registry, the Kubernetes API, and the
  internet on 443 for Snowflake and on 80 for the OCSP responders that tell
  its driver whether Snowflake's certificates are revoked, and on the ports
  of the Postgres databases whose rows it [counts](#row-counts). Only
  VictoriaMetrics may reach it, for its metrics.
- **What it may do in Kubernetes** (its Role): read the namespace's
  destinations and sources, write the destinations' status, and read only
  the destinations' key Secrets, by name, and, with a destination of a
  Postgres source, the Secret of the sources' passwords. With no destination
  it would read every Secret, so the template renders no sink then.
- **Metrics:** each destination's tables' rows, batches and bytes merged,
  how long each batch took, latest change, last catch-up, whether stopped,
  and failures by kind (authentication, account, privileges, a suspended
  warehouse, a schema change, a change that cannot land, or transient),
  and each destination's pace, scraped by VictoriaMetrics with the
  customer's labels
  ([metrics-labels.md](metrics-labels.md#snowflake-destinations)). The
  agent reports the lag of each destination's consumer group, the copy of
  its tables' positions, like any group's.
- **Alerts** ([alerts.md](alerts.md)): the customer hears when a
  destination's table is behind its source for longer than its pace and a
  threshold they set, unless nothing waits for it, or stopped; operators when the sink is down, keeps
  restarting or failing, or a table is two hours later than its pace; and
  both at once when a table's [row counts](#row-counts) differ, each
  with its section of [runbook.md](runbook.md). The rules are in
  `deploy/base/alerting/rules/snowflake-destinations.yaml`.
- **The timeline** ([timeline.md](timeline.md)) shows a destination's
  tables starting, stopping, resuming and being resynced, and the
  destination paused and resumed, which the provisioner records from the
  destination's status.
- **Usage:** the console's Usage page shows the rows each destination
  delivered per day, and the bytes of the changes they came from
  ([console.md](console.md#usage)).
- **Removing the last destination** removes all of the sink: its
  Deployment, KafkaUser, NetworkPolicy, ServiceAccount, Role and
  RoleBinding. A deleted destination's consumer group keeps its offsets
  until Kafka expires them, seven days after its last commit, as for any
  group without members. The customer's lag alerts leave out the
  platform's groups, and a destination made again under the name resumes
  from Snowflake's offsets, not the group's.

### Destinations

A namespaced `SnowflakeDestination` resource in `customer-<id>` describes
each destination (`api/v1alpha1`), and the destination controller in the
provisioner readies it for the sink (`internal/controller`):

- **Spec:** an ID, which with the name makes the destination's Snowflake
  names its own (`CHANGEPORT_<NAME>_<ID>`); the source it reads, a
  Postgres source's in `source` or a custom source's in `customSource`,
  exactly one of the two; the account identifier, database, schema and
  warehouse, in the forms `internal/snowflake` writes them; the tables,
  each a table of the source, or a custom source's `topics`; the messages
  every read skips, `skips`, which an admin chose in the console;
  `deletes`, `Mark` only for now, which keeps deleted rows marked; the pace,
  `intervalSeconds`, from a minute to a day, every 15 minutes by default;
  and `state`, `Running` or `Stopped`, as a source's. The source, the
  account, the database and the schema cannot change, as the destination's
  offsets live in the schema; the tables, the warehouse, the pace and the
  state may. The user and the role are not in the spec: their names follow
  from the name and the ID.
- **Status:** the key's public half; the last checks, each with its
  message; per table, its warehouse table, its state (`Pending`, `Refused`,
  `Creating`, `Loading`, `Merging` or `Stopped`), the rows merged and when
  the latest change merged committed in Postgres, or was written to a
  custom source's topic, with why it is refused or stopped, and the message
  a topic's table stopped at (`stoppedAt`); the phase (`Pending`, `Loading`, `Merging`, `Stopped` or
  `Failed`); and the conditions `Checked` and `Ready`. The controller
  writes `Pending` and `Refused`, and the sink the rest of each table's
  progress, with why it waits or stopped, but never a table the controller
  refused; the controller works the phase out from the tables.
- **The key:** generated in the cluster when the destination is created,
  into a Secret of its own, `changeport-snowflake-key-<destination>`, which
  the destination owns, so that it goes with the destination, and which
  only the sink and the controller read. It never leaves the cluster; the
  console shows only its public half, in the setup SQL. A destination made
  again under a deleted one's name gets a key of its own. A new key goes in
  the user's second key slot: the console shows
  `ALTER USER ... SET RSA_PUBLIC_KEY_2 = '...'`, the controller checks the
  new key, the sink moves to it, and the console shows the statement that
  unsets the old one, so that the sink is never without a working key.
- **The checks** (see [The console's checks](#the-consoles-checks)) run
  with the key, from the cluster, for at most two minutes: when the
  destination is created or changes, when its key does, when the console
  asks (`changeport.io/check-requested`, once the customer has run the
  setup SQL), and again while they fail, every minute for the first ten
  minutes since the destination last changed or the console asked, every
  five for the first hour, then every half hour. Passing checks do not run
  again by themselves, nor any while the destination is stopped, as the
  warehouse's check resumes it for a billed minute.
- **Deleting a destination** stops it and deletes its key. The warehouse
  tables stay, with their data, and so do the user, the role, the network
  policy and the offsets tables, which the console's cleanup SQL drops
  (`snowflake.CleanupSQL`), a plain statement each: a block that finds the
  offsets tables itself needs a running warehouse, which a resource monitor
  may keep off. The offsets tables of tables removed from the destination
  before are not in it, so its steps name their prefix; dropping the warehouse tables too is the
  customer's choice, with `DROP TABLE`.

### Custom sources' topics

A destination of a custom source lands each of its topics in a table named
after the topic, dots and dashes as underscores. The design is in
[custom-sources.md](custom-sources.md#landing-in-snowflake); in short:

- **Messages:** a key and a value in Avro, in Confluent's wire format, of
  the topic's own subjects, `<topic>-key` and `<topic>-value`. A value is
  an upsert of its row, read by the topic's latest value schema, so that a
  field an older writer lacks takes its default; a tombstone deletes the
  row its key names, and changes nothing before the topic has a value
  schema. When a row changed is when its message was written, the Kafka
  timestamp.
- **Where reading starts:** a table's first load, and its resync, read each
  partition from where the topic joined its source, or from its oldest
  message if that is later. What the customer wrote before the topic
  joined is not the source's, and never lands.
- **A message that breaks the rules** (not Avro, no key, a key that is no
  record of value fields, or another topic's schema) stops the table at
  it, the changes before it landed, with its partition, offset and what is
  wrong in the table's status (`stoppedAt`, set for a custom source's
  topics alone, as only they skip messages). An admin may skip it in the
  console, which adds it to `spec.skips`, audited; every later read skips
  it, a resync's included. A resync's copy that comes to such a message
  waits at it rather than failing, as its next attempt would stop there
  again (`resync.stoppedAt`), and is skipped alike. The custom source's
  page lists the destination's stopped tables and waiting copies.
- **Latest schemas that cannot land,** such as a value schema without the
  key's fields, are no message's fault: the table stops without a
  `stoppedAt`, and each catch-up tries again, so that it goes on once the
  customer registers a value version that can land (`ErrSchemasUnlandable`).
  A message whose key is of an earlier key version that cannot land is
  one to skip.
- **A topic that leaves its source** refuses its table, its rows kept, as
  a table a Postgres source no longer syncs does, and goes on once it joins
  again, at new offsets. What was written while it was out is not the
  source's, and the source's user no longer guarded it (`admin` may write
  it and add partitions): a table's position starts where its topic joined
  at the earliest and only moves on, so the sink stops a table whose
  position is behind where its topic joined, asking for a resync, which
  lands what was written since it joined again. The sink checks this
  itself, as the controller may never see the topic out of its source,
  such as when it is removed from the destination too, or leaves and joins
  again between two reconciles.
- **Partitions:** while a destination lands a topic, the console refuses
  to add partitions to it and the customer's `admin` user may not alter it,
  as more partitions would move its keys.

### Changing tables

The warehouse table follows its source table without the customer
touching Snowflake (`internal/sink/evolve.go`). A change of the table's
columns starts a new batch. Before that batch merges, the sink compares the
warehouse table's columns and primary key, as `INFORMATION_SCHEMA` and
`SHOW PRIMARY KEYS` have them then, with the batch's. Columns it made sure
of once it takes again without asking, until a catch-up of the table fails,
so a table whose columns do not change costs no such queries; each
catch-up of a destination reads the comments below of all its tables in
one query.

- **A column added** to the source table is added to the warehouse table,
  nullable. Snowflake commits DDL at once, outside the batch's transaction,
  so a sink killed after adding it adds nothing the next time. A second
  sink adding it at the same moment fails, reads the table again, finds the
  column there and goes on.
  - Its existing rows hold null in it, as Postgres fills an added column
    without logging the rows. Debezium's schema cannot say what Postgres
    gave them:
    - a constant default arrives as itself;
    - `now()`, `current_date`, `gen_random_uuid()` and `serial` arrive as
      their type's zero value: 1970-01-01, the zero UUID or 0;
    - an expression such as `(1 + 2)` arrives as no default;
    - a column added without a default and given one later shows the
      later default, though its existing rows are null.

    A zero cannot be told from a real `DEFAULT 0` or `DEFAULT false`, so
    using defaults would land wrong values. Null is never wrong.
  - The column's comment in Snowflake says so. Every catch-up reads the
    comments back, and the table's status says which columns its unchanged
    rows hold null in, and that a resync fills them.
- **A type widened** in Postgres changes nothing where the warehouse's type
  holds it already: every integer is a `NUMBER(38,0)`, every text a `TEXT`,
  every float a `FLOAT`, and times and timestamps of any precision land as
  microseconds (see [Types](#types)), as Snowflake changes no time's or
  timestamp's precision in place. A `numeric` of more digits at the same
  scale widens its `NUMBER` in place (`ALTER COLUMN ... SET DATA TYPE`).
- **A type narrowed** to one the warehouse's holds, such as a `numeric` of
  fewer digits, leaves the warehouse column as it is, wider, holding every
  value exactly.
- **A column dropped** stays in the warehouse table, its comment saying the
  source dropped it. Rows changed since keep the value they had in it, and
  new rows hold null. Added again, the column would have old values in the
  rows unchanged since, where Postgres has none, so the table stops for a
  resync instead.
- **What cannot change in place stops the table,** with the change and
  `resync the table` in its status, after the changes before it land:
  - a changed primary key;
  - a `numeric` of another scale, as Snowflake changes no number's scale;
  - a type changed to another, such as a `numeric` to `text` or a
    `timestamp` to `timestamptz`;
  - a column dropped and added again.

  Each catch-up finds the same and stays stopped, until the table is
  resynced, which gives the warehouse table the copy's columns and rows
  (see Resyncing a table).

Snowflake's limits, checked on the test account: `ALTER COLUMN ... SET
DATA TYPE` widens a `NUMBER`'s precision at the same scale, and refuses a
change of scale, of a timestamp's or time's precision, or of one type to
another.

**Tables added and removed:**

- A table added to the source and to the destination lands from the
  start of its topic, the source's snapshot of it first, then its changes.
  One added to the destination long after the source began to sync it,
  whose topic's retention dropped its first changes, starts in place: the
  source copies it again first (see Resyncing a table).
- A table the source no longer syncs stops, refused, and its status says
  why. Its warehouse table, the customer's, keeps its rows. Its topic stays
  too, so a source that syncs it again copies its rows anew, but not the
  deletes made meanwhile: a table that had landed stays refused, with
  `resync the table` in its status, until it is resynced. The destination
  controller records since when it missed changes (`missedChangesSince` in
  its status) and lets it through once the sink reports done a resync
  asked for since then. One asked for earlier may have copied rows the
  table then deleted unseen, so the sink fails such an attempt of a table
  that missed changes, and starts none.
- A table removed from the destination is no longer landed. Its warehouse
  table and its offsets table stay, so that one added back goes on from its
  position, or learns from it what the topic's retention dropped meanwhile.
  Its resync, if one ran, is forgotten, and the copy dropped.

### Resyncing a table

A resync copies a table anew from the source and replaces its warehouse
table's rows with the copy, once the copy has caught up, so that the table
ends equal to the source's rows (CHA-99). It puts right what stops a table:
a change the warehouse table cannot follow, changes the topic's retention
dropped, a topic made again, deletes missed while the source did not sync
the table, and rows the customer changed by hand.

- **Asking:** an admin asks on the table in the console (`POST
  destinations/{destination}/resyncs`). The console writes the annotation
  `changeport.io/resync-requested`, a JSON object of `schema.name` to the
  request's time, by read, change and update, so that two requests at once
  both stay. An annotation rather than a field of the spec, so that asking
  does not change the generation, which would run the checks again. Asking
  again while one runs starts over. A missing entry asks for nothing. The
  console refuses to ask while the destination is stopped, being deleted,
  refused or waiting for its source (409), and for a table the destination
  does not deliver, the source does not sync, or that is refused for
  another reason than changes it missed (400); each table in the API says
  whether it can be resynced (`resyncable`).
- **The API** describes a table's latest resync: `Requested` while the
  annotation holds a request the sink has not reported, then the sink's
  `Copying`, `Done` or `Failed`, with the source's rows copied and its
  estimate while it copies the table again for the attempt.
- **Snowflake holds the truth.** The table's offsets table has six columns
  for it: `REQUEST`, the request a table's row last
  had or an attempt's row serves; `RESYNC_OF`, the warehouse table an
  attempt replaces; `RESYNC_FROM`, the offset it started from;
  `RESYNC_MERGED`, whether its copy merged into its table; `RESYNC_FAILED`,
  why it failed; and `RESYNCED_AT`, when a table's last resync was done. A
  table and a copy have a row per partition; `RESYNC_FROM` is each
  partition's, and the rest is written alike on every row. A
  table's request is done when its row's `REQUEST` holds it, in progress or
  failed while an attempt's row holds it, and otherwise new. The sink
  reports the resync into the table's status from those rows at every
  catch-up, so a status write that failed is written again; nothing is
  decided from the status.
- **An attempt** has an ID of its own, 8 random characters, so that a
  restarted attempt never counts the scan of an earlier one. Its copy is the
  table `_CHANGEPORT_RESYNC_<KEY>_<ATTEMPT>`, with the key of the table's
  offsets table (names starting `_CHANGEPORT_` are
  Changeport's), and its rows in the offsets table are the copy's position:
  `TABLE_NAME` the copy's name, `RESYNC_OF` the warehouse table, `REQUEST`
  the request, `RESYNC_FROM` and `NEXT_OFFSET` the end `E` of what the
  source had committed to each partition when it started. Starting is one locked
  transaction, which inserts the row only if no attempt holds the request,
  so that two sinks start one, and deletes the table's other attempts'
  rows. It inserts nothing either when the table's row holds the request,
  so that a sink that read the rows before another finished the request
  does not run it again. The sink then drops the table's copies with no row,
  listing the copies
  before reading the rows, so that a copy made after its row was read is
  spared.
- **The scan:** the table's status says the attempt is copying, with its
  key `<destination>/<attempt>`, only once its row is in Snowflake. The
  source controller then has Debezium copy the table again (cdc.md), with a
  signal sent after `E`. A scan that starts after offset `E` writes every
  row that exists when its chunk is read, as a read or as a change after
  `E`, so the topic from `E` on, through the scan's end, holds the table as
  it is. Rows deleted before `E` are not in it.
- **The copy** catches up like a table, from its row's position, at each
  catch-up and whenever the sink is woken for it. It creates the copy table
  on its first change, and records in its row that it did. Unlike a table,
  it writes neither the table's status nor its metrics nor the consumer
  group's offsets, only the resync's progress, and it only updates its row,
  never inserts it, so that a sink still running a finished attempt cannot
  bring the attempt back. A copy that cannot land a change, whose topic was
  made again, or whose changes retention dropped, fails the attempt, with
  why, as does a scan that failed; a failed attempt stays failed until the
  next request, so that it is not tried again and again, each time a scan
  of the customer's table. A copy table that disappears once the copy
  merged fails it too, rather than being made again without its first rows.
- **Unchanged large values:** a row the copy first gets from an update,
  rather than a read, has no value in the columns the update left alone,
  such as a long text (see Unchanged large values above). The copy keeps a
  column of its own, `_CHANGEPORT_UNSEEN`, listing those columns for the
  row, narrowed as later changes give them, and the replace takes their
  values from the warehouse table.
- **The warehouse table** keeps catching up meanwhile, as it would without
  the resync, so it stays readable and as fresh as it can be: one stopped
  stays stopped, though its status says a resync is under way rather than
  that it stopped. A table refused because it missed changes stays refused,
  and only its copy runs. Whatever the resync's first steps fail with, the
  warehouse table still catches up.
- **Done** is when, in one catch-up, the source's status says the scan is
  done and serves the attempt's key, read before the topics are listed, and
  the copy has caught up with the end listed then. The source's topics are
  written in exactly-once transactions, the scan's notifications among the
  records, so by then every row of the scan is committed before that end.
- **The replace** keeps the table, so its grants, policies, tags, streams
  and comments stay, as `SWAP WITH` would not, which moves them with the
  rows (checked on the test account):
  1. Policies on the warehouse table that would make the replace go wrong
     fail the resync, saying so, before the table changes: a row access
     policy, which would hide rows from it; a projection policy, which
     would fail its read of the old rows; and a masking policy on a column
     whose values it takes from the old rows, which it would keep masked:
     those the copy lacks, those a row of the copy never had a value in,
     and those it drops and adds again.
  2. The warehouse table takes the copy's columns, each step safe to do
     again: it is created if it does not exist; columns are added, widened,
     or dropped and added with their new type; its primary key is replaced;
     and Changeport's comments on its columns follow the copy's: that the
     source added a column stays only where the copy says so, and that it
     dropped one is cleared from the columns the copy has. The customer's
     comments, and the columns the copy does not have, stay. These steps
     run only once the replace is due, and a column changed this way reads
     empty until the replace commits.
  3. One request, one transaction, after the lock row: it decides once
     whether to replace, into a variable, `$OK`: the attempt's rows exist
     and are not failed, and no row of the table of the copy's topic is
     ahead of the copy's of its partition (rows of another topic are not). Every
     statement after it does nothing unless `$OK`: it keeps the table's rows
     in a temporary table made before the transaction, deletes them, and
     inserts the copy's, taking from the kept rows the columns the copy
     does not have (dropped from the source, or the customer's own) and
     those `_CHANGEPORT_UNSEEN` lists; then it replaces the table's rows
     with the copy's, each with its position and topic, `TRUNCATED_AT` the
     greater of the copy's and its partition's `E - 1`, and `REQUEST` the
     request, so that a topic made again with fewer partitions leaves no
     row of the old one, and deletes the attempt's rows. Its last
     statement returns `$OK`.
  4. Only a replace that returned `$OK` drops the copy table and reports
     the resync done. Otherwise another sink moved the table past the copy,
     or replaced it already, and the next catch-up looks again. A replace
     that fails with a fault of the table (`snowflake.Classify`) fails the
     attempt, saying which columns it made anew, which stay empty until a
     resync is done; other failures are tried again.

  Readers see the old rows until the transaction commits, then the copy's,
  and the next offset still only ever grows. `TRUNCATED_AT = E - 1` makes
  the resync act as a truncate at `E`: a sink thought dead, still merging a
  batch from before `E`, can bring back no row the copy left out, as a
  MERGE leaves out changes older than the table's latest truncate. Its
  changes from `E` on meet rows that hold them already. The replace holds
  the lock row for its DELETE and INSERT, so another sink's batches of the
  destination wait meanwhile, at most `LOCK_TIMEOUT`.
- **A copy with no table,** having merged nothing, as for a table with no
  rows and no changes since `E`, replaces the rows with none, the columns
  as they are.
- **Starting a table whose topic lost its first copy:** a table with no
  position, whose topic no longer starts at 0, and with no warehouse table,
  starts in place: its row is recorded at `E` with `REQUEST = start`, the
  source copies it again with the key `<destination>/start-<E>`, and the
  table is loading until that scan is done and merged. One whose warehouse
  table exists, such as one taken over from an earlier destination,
  resyncs with a copy instead, as the table may hold rows Postgres no
  longer has. Both report a resync with the request `start`.
- **Waking:** a destination's pace can be a day. The supervisor wakes a
  destination's engine when a table's request or its attempt's scan
  changes, but not when only the sink's own reports do, and the engine
  then does only the resync's work for those tables, between its
  catch-ups, so a resync takes as long as the scan, not a day more. A
  catch-up of the whole destination also forgets the attempts of tables it
  no longer delivers, and drops their copies.
- **What it costs and what others see:** the scan reads the table as the
  first copy did, read-only. Every reader of the topic gets the table's rows
  again, other destinations of the source among them, which merge them as
  changes, each a full MERGE of the table; the destination's own warehouse
  table merges them too. Streams on the warehouse table see every row
  deleted and inserted again. Rows deleted before the resync are no longer
  kept, marked, in the table.

## Types

How each Postgres type a source allows arrives, as Debezium writes it with
the source's settings, and the Snowflake type it lands as
(`internal/snowflake/types.go`). A batch reaches Snowflake as text, which
each column turns into its type with formats given in full, so that no
session setting of the customer's account changes how a value is read.
`TestEachTypeLandsExactly` lands each type in the test account, from
messages a source wrote on kind (`testdata/debezium-types.json`), and
reads each value back:

| Postgres | Arrives as | Snowflake |
|---|---|---|
| `smallint`, `integer`, `bigint` | int or long | `NUMBER(38,0)` |
| `numeric(p,s)` | decimal at scale s | `NUMBER(p,s)`; above 38 digits, `TEXT` |
| `numeric` without a precision | a value and its own scale per row (`VariableScaleDecimal`) | `TEXT`, exact (see below) |
| `money` | decimal at scale 2 | `NUMBER(38,2)` |
| `real`, `double precision` | float or double, `NaN` and infinities too | `FLOAT` |
| `boolean` | boolean | `BOOLEAN` |
| `text`, `varchar`, `char(n)` | string; `char` keeps its padding | `TEXT` |
| `bytea` | bytes | `BINARY` |
| `date` | days since 1970 (`Date`) | `DATE` |
| `time(0)` to `(3)` | milliseconds since midnight (`Time`) | `TIME(6)`, so that widening it changes nothing |
| `time`, `time(4)` to `(6)` | microseconds since midnight (`MicroTime`) | `TIME(6)` |
| `timetz` | string, in UTC (`ZonedTime`) | `TIME(6)`, in UTC |
| `timestamp`, `timestamp(4)` to `(6)` | microseconds since 1970 (`MicroTimestamp`) | `TIMESTAMP_NTZ(6)` |
| `timestamp(0)` to `(3)` | milliseconds since 1970 (`Timestamp`) | `TIMESTAMP_NTZ(6)`, so that widening it changes nothing |
| `timestamptz` | ISO 8601 string in UTC (`ZonedTimestamp`) | `TIMESTAMP_TZ(6)` |
| `interval` | microseconds (`MicroDuration`), a month taken as 365.25 / 12 days | `NUMBER(38,0)` of microseconds |
| `uuid` | string (`Uuid`) | `TEXT` |
| `json`, `jsonb` | string (`Json`) | `VARIANT`, parsed |
| arrays, such as `int[]`, `text[]`, `numeric(6,2)[]`, `date[]` | array | `ARRAY`, numbers exact, other elements as their column's text |
| enums | string (`Enum`) | `TEXT` |
| `inet`, `cidr`, `macaddr`, `xml`, `tsvector`, ranges | string | `TEXT` |
| `bit(n)`, `varbit` | bytes (`Bits`), least significant first | `TEXT` of 0s and 1s, as wide as a `bit(n)`; a `varbit`'s leading zeros, which Debezium drops, are lost |
| `point`, PostGIS `geometry` | the WKB and the SRID (`geometry.Point`, `geometry.Geometry`) | `GEOMETRY`, with its SRID |
| PostGIS `geography` | the WKB (`geometry.Geography`) | `GEOGRAPHY` |

The names in parentheses are Debezium's semantic types, which the registry's
schemas carry as `connect.name` and the sink reads to tell, for one, a
`timestamp`'s microseconds from a `timestamp(3)`'s milliseconds: the Avro
types alone are the same. Where Snowflake cannot hold a value exactly:

- **`numeric` without a precision** can hold more digits than any Snowflake
  `NUMBER`, and a different scale in every row, so it lands as exact text
  rather than rounded, and so does a `numeric(p,s)` of more than 38 digits,
  or with a negative scale or one above its precision, as Postgres 15
  allows.
  The docs say so, and that a precision of 38 or fewer digits on the column
  makes it a number.
- **`NaN` and infinities in a `numeric`** arrive as null, and a row with one in
  its key does not arrive
  ([cdc.md](cdc.md#numbers-that-cannot-be-written)). A `NaN` or an infinity in a `real` or `double precision` lands
  as Snowflake's, but in an array as the text `"NaN"`, `"inf"` or `"-inf"`,
  as JSON has no such numbers.
- **`infinity` and `-infinity`** in dates and timestamps land as the last
  and first moments Snowflake holds, 9999-12-31 23:59:59.999999 and
  0001-01-01 00:00:00, and a `time` of 24:00:00 as 23:59:59.999999: the
  nearest Snowflake has. Debezium writes them as particular values, which
  the mapping knows.
- **Years before 1 or after 9999,** which Snowflake does not hold, stop the
  table with the column and the row's key, as do values larger than
  Snowflake's 16 MB, or 8 MB for a binary value.
- **`interval`** arrives as microseconds with months approximated, and lands
  as them. Debezium can write ISO 8601 durations instead
  (`interval.handling.mode: string`), exact, but that would change the
  source's topics for the customers who read them; a customer who needs
  exact months asks.

### Plain Avro

Producers of the customer's own write Avro's own types, without Debezium's
semantic types (custom sources, designed in #286). A schema of Debezium's
(`io.debezium.*`) keeps the mapping above, and one it does not know stops
the table; any other lands by its Avro type and logical type (CHA-111),
Kafka Connect's (`org.apache.kafka.connect.data.*`) included, as a producer
the customer runs on Kafka Connect writes them. `TestPlainAvroTypesMapExactly` and
`TestPlainAvroTypesLandExactly` write each type as the sink reads it, the
second into the test account, and read it back:

| Avro | Snowflake |
|---|---|
| `int` with `date` | `DATE` |
| `int` with `time-millis`, `long` with `time-micros` | `TIME(6)`: milliseconds land as microseconds, as Debezium's times do |
| `long` with `timestamp-millis` or `timestamp-micros` | `TIMESTAMP_TZ(6)`, in UTC, which Avro's timestamps count from |
| `long` with `local-timestamp-millis` or `local-timestamp-micros` | `TIMESTAMP_NTZ(6)`; the sink runs in UTC, as hamba/avro reads a local timestamp through the process's zone |
| `bytes` or `fixed` with `decimal(p,s)` | `NUMBER(p,s)`, by Avro's own precision; above 38 digits, `TEXT` |
| `string`, and `string` with `uuid` | `TEXT` |
| `enum` | `TEXT`, the symbol |
| `fixed` | `BINARY` |
| `map`, and a `record` | `VARIANT`, a JSON object: each value as its own column would land it, arrays and objects nested, and a record that holds itself as deep as the value goes |
| `int`, `long`, `float`, `double`, `boolean`, `bytes`, `array` | as for Postgres above |

- **An optional field,** a union of `null` and one type, lands as that type.
  A union of several types has no one column to land in: it stops the
  table, naming them.
- **Kafka Connect's `Decimal`** without `connect.decimal.precision` lands as
  `NUMBER(38,s)`, as Debezium's `money` does, whatever its Avro precision.
- **A record's value without one of its fields,** which its schema does not
  allow, stops the table rather than landing the field as null.
- **`NaN` and infinities** in a map or a record land as the text `"NaN"`,
  `"inf"` or `"-inf"`, as in an array.
- **Years before 1 or after 9999,** and a `fixed` with `duration`, stop the
  table, as above.

## Cost

Snowflake bills a warehouse by the second while it runs, at least a minute
each time it resumes, at 1 credit an hour for an extra-small one. The spike
found a batch's work small: loading took 1 to 7 seconds and the MERGE 1 to
3.5 seconds for 1,000 to 100,000 changes, into tables of up to ten million
rows. A warehouse that suspends a minute after its last query therefore
costs about a minute a catch-up for a destination of a few tables, and the
pace decides the bill:

| Pace | Warehouse awake | Credits a month, extra small |
|---|---|---|
| Streaming, 5 tables busy around the clock | Always | about 900 |
| Streaming, a change every 10 minutes | about 6 minutes an hour | about 80 |
| Every 5 minutes | about 13 minutes an hour | about 150 |
| Every 15 minutes | about 4 minutes an hour | about 50 |
| Every hour | about a minute an hour | about 13 |
| Every 6 hours | about 4 minutes a day | about 2 |

Streaming was measured for an hour on 27 December 2026 (CHA-141), two
destinations side by side:

| | 5 tables, a change a second in each | 1 table, a change every 10 minutes |
|---|---|---|
| Warehouse awake | the whole hour: 1 credit | 6.3 minutes: 0.1 credits |
| Merges | 1,165 | 6 |
| Cloud services | 0.34 credits | 0.002 credits |

A busy source keeps the warehouse awake, 730 credits a month, and each merge
uses about 0.0003 credits of Snowflake's cloud services besides, whatever it
lands. Snowflake bills those only past a tenth of the day's warehouse
credits, over the whole account, so 5 busy tables come to about
730 + 249 - 73 = 900. Each table more that changes all the time adds about 50
a month, at 4 merges a minute, which is why a table gathers its changes for
15 seconds. The bill follows the hours in which a source changes: one busy
for 10 hours a day costs less than half.

A destination of many or large tables keeps the warehouse awake longer
each catch-up: about 3 seconds for each table that changed. The console
estimates from the tables' count before the destination starts, and from
the warehouse's seconds each catch-up took afterwards, which the sink
reports. The first copy of each table, and a resync, cost the time they
take once. Tables much larger than ten million rows were not measured; the
MERGE's time grows with the micro-partitions it reads, and CHA-93 measures
them. The console shows this when the pace is chosen, and the default is
every 15 minutes. A warehouse the customer runs for other work anyway costs only the
seconds of each batch. Snowflake's serverless loading (Snowpipe Streaming)
would cost less than streaming, but lands rows rather than merging them,
so it would need a merge of its own after it, with its own way of keeping
results exactly once; it is a later option for customers who want minutes
cheaply.

## Keeping the customer's account safe

- **Least privilege:** the role may use the one warehouse and the database,
  and create tables in the one schema; it owns the tables it creates, so it
  may change them, and nothing else. The temporary tables and stages the
  sink loads batches through need no privilege but the schema's usage.
  The role is granted to `SYSADMIN`, so that the account's administrators
  see its tables.
- **No password:** the user is a service user with a key pair, whose private
  half never leaves the cluster.
- **Credits:** the sink resumes the warehouse only to load and merge a batch,
  and the docs suggest a resource monitor with a monthly cap for a warehouse
  of Changeport's own.
- **Their data:** the sink holds a batch only until it commits; nothing is
  kept outside the customer's Kafka and the customer's Snowflake.

## Whether a table has everything

The console says for each table whether it has every change of its source,
within a minute of the change (CHA-122). `internal/delivery` decides it, for
the destination's page, the destinations' list and the overview's map, from
what is measured on the way:

| State | When, the first that holds | From |
| --- | --- | --- |
| none | The destination is paused or being deleted, or the table refused or stopped, which its own label says | The destination's spec and status |
| Late | It last caught up, or without a catch-up began landing, longer ago than its pace and the customer's threshold of the alert, and is not known to have nothing waiting | The sink's `changeport_sink_caught_up_timestamp_seconds` and `changeport_sink_landing_since_timestamp_seconds` |
| Starting | It has not caught up once, or its existing rows are not all there: its first copy waits, runs or failed, or the last of its rows have yet to merge | The same, with the source's `status.tables` (`snapshot`, `copied`) and the destination's |
| SourceBehind | Its Postgres source has not confirmed what its database held 20 seconds before, so changes may be missing that nothing counts | The source's `status.slot.behindSince` ([cdc.md](cdc.md#keeping-the-customers-database-safe)) |
| Unknown | Its lag or its source's slot was last measured over 45 seconds ago, or never | When each was measured |
| Waiting | Changes wait in Kafka for its next catch-up | The agent's lag of the group `changeport.sink.<destination>` |
| Unknown, again | Nothing waited, but that was measured before the source read its database again, after it was behind or its slot went unread for over 45 seconds: what it read since is not counted yet | The source's `status.slot.recoveredAt` |
| UpToDate | None of these | |

- **A missing measurement** never shows as up to date, nor hides a late
  table or its alert, which follows the same rule.
- **Its lag counts only once it caught up.** Kafka keeps the consumer group
  of an earlier destination of the name, whose position says nothing of the
  new one's table.
- **Its lag counts only when every partition's is known.** One the agent
  cannot look up leaves the last measurement, which soon is too old to
  count. A partition added since the last catch-up, on which the group has
  no position, waits whole.
- **Counts are of Kafka's messages,** so they read "about": a deleted row is
  two, its change and its tombstone.
- **The next catch-up** is the sink's
  `changeport_sink_next_catch_up_timestamp_seconds`. A changed pace sets it
  at once.
- **A custom source's topic** has no database to compare with: what its
  programs have not sent is not known.
- **Nothing here reads Snowflake,** so watching costs the customer no
  credits. Whether the rows are all there is what the
  [row counts](#row-counts) tell.

How soon it shows, at worst by the steps' intervals, and as the browser test
measured it on kind (`web/e2e/clerk/destinations.spec.ts`, eight runs):

| What happened | Steps | At worst | Measured |
| --- | --- | --- | --- |
| A change waits in Kafka | measured every 15 s, scraped every 15 s, read by the page every 10 s | 40 s and a few seconds of work | 20 to 33 s |
| The source stopped reading | checked every 15 s, unconfirmed for 20 s, read by the page every 10 s | 45 s and a few seconds of work | 20 to 40 s |

Once the source may read again, a table without changes says that it is up to
date after 50 to 61 seconds (four runs): the connector reconnects, and then
the lag is measured anew. Until the slot confirms again it says "Can't
confirm", and from then until the new lag "Can't tell right now".

## Row counts

The sink counts each table of a Postgres source in Postgres and in Snowflake
about once a day, and compares the two exactly, whatever is written
meanwhile, so that a row Changeport lost, or landed twice, is found within a
day (CHA-142; the design and its measurements are in
[2026-12-30-row-count-checks-design.md](superpowers/specs/2026-12-30-row-count-checks-design.md)).
Custom sources' topics have no database to compare with.

**One check** (`internal/rowcount`, `internal/sink/checkrun.go`):

1. Postgres is counted in pieces along the primary key, each a query of its
   own, with the snapshot it saw. A piece aims at 100 ms, between 1,000 and
   100,000 rows, and the check rests three times as long after each, so that
   it keeps one connection busy for at most a quarter of the time. Rows with
   a `NaN` or an infinity in their key are not counted, as the source leaves
   them out and says so ([cdc.md](cdc.md#numbers-that-cannot-be-written)). No
   transaction spans two pieces, so nothing holds back the database's
   cleanup.
2. Once the source has read up to where the count ended, and the warehouse
   table has the topic up to there, Snowflake is counted in one statement,
   with the offset the table had then.
3. The changes of the topic between the two, from 10 minutes before the
   count, correct it: each transaction's changes count for a piece only if
   its snapshot did not see them.
4. If the counts differ, the sink first saves a copy of the warehouse table,
   `_CHANGEPORT_COUNTED_<key>`, with Snowflake's `CLONE`; the status names it
   before it is made, so that none is forgotten. It then finds the
   ranges of keys that differ, where the key is a number, a UUID or a date,
   and counts both sides a second time, for which the table catches up at
   once whatever its pace. Only a difference found twice is
   one; a first count that differed and a second that did not is logged, as
   a fault of ours.

**When** (`internal/sink/checks.go`, `checkplan.go`): as soon as a first
copy or a resync has landed, daily after that, and when an admin asks
(the annotation `changeport.io/row-check-requested`), which also has the
table catch up at once. One table of a customer is counted in Postgres at a
time, over one connection; a second one compares keys whose order only
Postgres knows, as of texts, and rests as the count does. At a pace slower
than 15 minutes, the checks start early enough that all the tables due are
counted by the next catch-up. Snowflake is counted right after the table merged changes, while the
warehouse runs anyway; the tables without changes are counted together, which
wakes the warehouse once a day at most. An attempt without a result is made
again after an hour, then after two, four and so on up to a day, as counting
a large table in vain costs the database as much.

**What is kept,** in the destination's status, per table: the last result
(`Match`, `Known` or `Differs`), both counts, when, up to 10 ranges, the
copy's name, and why the last attempt gave no result. A check without a
result never replaces the last one: a difference stays, and its alerts fire,
until a check matches or the table is resynced. Logs and status hold counts
and ranges of keys, no other values, and never a range of text keys.

**Partitions.** Postgres publishes nothing when a partition is dropped,
detached, attached or truncated by itself, so Snowflake keeps, or lacks, its
rows. A difference first seen after the table's partitions changed is
`Known`, and does not alert; from then on the counts must differ by exactly
that much, or Snowflake lack fewer of an attached partition's rows, which land
once they change. Fewer rows too many do alert, as lost rows look the same: a
truncated partition that gets its old keys back is resynced first. New
partitions without rows explain no difference, and new ones with rows only
rows that Snowflake lacks. A loss between the same two checks as such a change
is hidden in it, so a table of which a partition is dropped every day is not
protected.

**What equal counts do not prove:** that the rows' values match, or that no
row is missing while another is one too many. The console and the docs say
that row counts match, never that tables are identical.

**What it may do:** the sink signs in to the source's database as the
source's role, with the password the Connect worker uses, from the same
addresses; the setup SQL grants nothing more. `cdc.Guard` keeps it from
private addresses, as it does the other programs that connect to customers'
databases.

**The alerts** ([alerts.md](alerts.md)): `SnowflakeRowCountsDiffer` tells
the customer, and `SnowflakeRowsLostOrExtra` pages us, in the same
evaluation ([runbook.md](runbook.md#a-snowflake-tables-row-counts-differ)).

## The console's API

The console's pages use these routes, under `/api/customer`
(`api/openapi.yaml`, `internal/console/destination_handlers.go`), as they do
a source's ([cdc.md](cdc.md#the-consoles-api)). Members of the customer's
organization read destinations; only its admins change them, and each
change is in the audit log.

| Route | What it does |
| --- | --- |
| `GET destination-options` | The paces, each with the credits it uses a month, the default pace, the most tables, and the addresses Changeport signs in from |
| `GET destination-tables?source={source}` | The table picker: each of the source's tables with its warehouse table, why it cannot land, such as a name of Changeport's, and the source's other tables that would land in the same warehouse table, of which a destination delivers one |
| `GET`, `POST destinations` | Lists destinations, or creates one, with an ID the console chooses, and answers with its setup SQL |
| `GET`, `PATCH destinations/{destination}` | A destination with its checks, its setup SQL and each table's progress; or changes its tables, warehouse, pace or state |
| `DELETE destinations/{destination}?confirm={destination}` | Deletes a destination, with its name typed, and answers with its cleanup SQL |
| `POST destinations/{destination}/checks` | Asks the destination controller to check the account again, once the customer has run the setup SQL |
| `POST destinations/{destination}/resyncs` | Asks for a table, `{schema, name}`, to be resynced (see Resyncing a table), for admins |
| `POST destinations/{destination}/row-checks` | Asks for a table's rows, `{schema, name}`, to be counted now (see Row counts), for admins |

- **The key and the setup SQL:** the destination controller generates the
  key in the cluster, and the console never sees its private half. The
  controller writes the public half into the status before it runs the
  first checks, which take up to two minutes against a slow or mistyped
  account. Creating a destination waits up to 10 seconds for it, so that
  the answer holds the setup SQL; a destination whose key comes later says
  so, and has the SQL once it does. The SQL is the same each time the
  destination is read, and running it again changes nothing, so a changed
  warehouse needs only the SQL run again.
- **The checks:** the console cannot sign in to the account, as only the
  controller and the sink read the key. It asks the controller, through
  the annotation `changeport.io/check-requested`, and a destination says
  `checking` until checks have run for it as it is. A stopped destination
  is not checked, as the warehouse's check resumes the warehouse, nor one
  the controller refused or whose source is missing: asking for its checks
  says why.
- **Changes:** the controller and the sink write a destination's status as
  its tables merge, which changes its version. A change names only the
  fields it changes, so one that finds the destination changed meanwhile
  is made again on the destination as it then is, up to five times.
- **Validation:** the console refuses what the resource or the controller
  would, with the same words: a name, account, database, schema or
  warehouse Snowflake or Kubernetes would not take; a pace that is not one
  of the paces; tables the source does not sync, twice, or whose warehouse
  tables collide or are Changeport's; a destination of the source into a
  schema an older one delivers it into; and a warehouse table another
  destination into the schema has the stronger claim on, by the
  controller's rules (see [Guardrails](#guardrails)). A destination or
  table the controller refused claims nothing.
- **Delivery:** each table's `delivery` says whether it has everything
  ([Whether a table has everything](#whether-a-table-has-everything)): its
  state, how many messages wait and since when the oldest, when it last
  caught up and when it next does, and since when its catch-ups fail or its
  source is behind. When it last caught up is looked up over 30 days, as
  long as VictoriaMetrics keeps samples, so that a sink that is down does not
  hide it, and the console leaves out what was reported before the
  destination was created, of an earlier destination of the name. Without
  the metrics store, the state is Unknown.
- **Access:** the console's service account may read and change
  `SnowflakeDestination` resources, but not their status, and neither read
  nor create their key Secrets. `hack/console-access-test.sh` checks that
  on kind.

## The console's checks

Each with a plain-language reason when it fails (CHA-91):

- **Reachable:** an account answers to the identifier.
- **Network policy:** the user's network policy lets Changeport's address
  in.
- **Authentication:** Changeport's key signs in as the user.
- **Role:** the user has the destination's role.
- **Schema:** the role may use the database and the schema.
- **Privileges:** the role may create tables there, which the check does
  with one of the destination's own that it drops at once, and temporary
  tables and stages.
- **Tables:** no table of another role that the destination's role sees
  takes a warehouse table's name. Snowflake lists a table to no role without
  a privilege on it, yet creating one of its name fails: the sink finds such
  a table when it creates the warehouse table, and stops that table with the
  reason. A probe of creating and dropping a table would race with a sink
  creating it.

  A table an earlier destination of the source left, which went to the role
  that dropped that destination's, fails the check too, which gives the
  statements that hand it to the new destination's role:
  `GRANT OWNERSHIP ON TABLE ... TO ROLE ... COPY CURRENT GRANTS`. The new
  destination, which has no position of the table, merges its topic into it
  from the start, or, if the topic's retention dropped its first messages,
  resyncs it with a copy (see Resyncing a table).
- **Warehouse:** the role may use the warehouse, and it runs a query, which
  a warehouse a resource monitor has suspended does not. It comes last, as
  the only check that resumes the warehouse: checks that fail before it cost
  no credits, however often they run again.

The checks sign in without the role or the warehouse first, as signing in
with either fails without saying which, and take each on in turn, stopping
at the first that fails. A user that is another destination's is the
guardrails' to refuse, as the destination's resource knows the others.

## Guardrails

- One destination per source per schema, and a Snowflake user per
  destination; two destinations may share an account. Of two destinations
  of one source into one schema, the later is refused. Of two of different
  sources that would deliver into one warehouse table, the one whose table
  the sink has started keeps it, and otherwise the earlier; the other's
  table is refused. A destination or table that is refused claims no
  warehouse table, and a table the source does not sync is refused.
- A table's warehouse name is its Postgres name, without its schema. A name
  Snowflake would take without quotes lands in upper case, as Snowflake
  keeps unquoted names, so that `orders` is `ORDERS` and queries need no
  quotes; any other name, such as `order-items`, lands exactly, and queries
  quote it. Two tables that would share a name, such as `public.users` and
  `auth.users`, are refused: one of them goes to another destination, in
  another schema. So are names starting with `_CHANGEPORT_`, Changeport's
  own. Columns follow the same rules.
- Streaming, or a pace from every five minutes to once a day. A destination
  made with a pace of a minute, before streaming, keeps it.

## What the spike proved

Against the Snowflake test account (CHA-90), with the tests in
`internal/snowflake`:

- **Key-pair sign-in works** for a service user with no password, with
  `gosnowflake` and nothing else.
- **A batch applied twice changes nothing,** writing no row again; an
  earlier batch does not move the next offset back; and a delete, kept as a
  mark with the row's last values, cannot be undone by an older change
  (`TestMergeKeepsEachKeysLatestChangeOnce`).
- **A transaction sent as one request survives the sink's death:** killed
  two seconds into a fifteen-second request, the sink's batch and offsets
  committed together after it was gone
  (`TestASinkKilledDuringItsOneRequestTransactionLeavesItWhole`).
- **A transaction of separate requests does not:** killed with its MERGE
  done, the sink left the transaction open, and the restarted sink's MERGE
  waited for its lock until the session's lock timeout. Aborting the dead
  transaction, which the same user may, freed the table, and the dead
  sink's MERGE had never happened
  (`TestASinkKilledInAnOpenTransactionLeavesItHoldingLocks`).
- **Loading and merging take seconds,** on an extra-small warehouse, over
  two runs (`TestMeasureLoadingAndMerging`, with `SNOWFLAKE_SPIKE=1`), into
  a temporary table of seven columns. At 10,000 rows and more, the bound
  arrays went through gosnowflake's own stage:

  | Rows | Bound arrays | PUT and COPY | MERGE, inserts | MERGE, updates |
  |---|---|---|---|---|
  | 1,000 | 1.2 to 1.3 s | 3.1 to 3.8 s | 1.0 to 1.2 s | 1.1 s |
  | 10,000 | 2.0 to 2.6 s | 2.6 to 3.0 s | 1.1 to 1.4 s | 1.0 to 1.2 s |
  | 100,000 | 9.4 to 9.5 s | 3.5 to 6.6 s | 1.2 to 1.7 s | 1.9 to 2.2 s |

- **A MERGE into ten million rows takes seconds too**
  (`TestMeasureMergingIntoALargeTable`): 3.0 to 3.5 seconds for 1,000 to
  100,000 changes of keys spread over the whole table, 1.0 to 2.1 seconds
  for the newest 1%'s keys, as an application's updates mostly are, and 0.8
  to 1.7 seconds for new rows.

- **Every column type decodes,** in a spike on kind (to become CHA-91's
  type mapping test): a table with a column of each type, read
  `read_committed` from its topic and decoded with `internal/tail`'s registry
  client, through a snapshot, an update, a delete and an insert. It found
  the unchanged large value's placeholder, the key-only delete and the
  variable-scale `numeric` above, and that the registry's schemas carry
  Debezium's semantic types.

## Testing

- **`internal/snowflake`'s and `internal/sink`'s tests** run against the
  Snowflake test account (README.md, Snowflake), each in a schema of its
  own, `RUN_<time>_<random>`, which the test drops; a test drops the
  schemas of runs that crashed, and aborts their transactions, after an
  hour. `just snowflake-test` runs them with the account in `.env`; `just
  test` skips them unless the environment has the account, as CI's Go job
  does for the changes that need them.
- **The engine's** (`internal/sink`) read a simulated source on an
  in-process Kafka (kfake), whose connector writes each poll in a
  transaction, and land it in the test account: changes, an aborted
  transaction, a truncate and changes delivered twice; a sink killed
  between every two steps of a batch, each resuming where the last left
  off; two sinks at once; tables whose changes are gone; changes that
  cannot land; and a warehouse missing and then back. Each ends with the
  warehouse table equal to the source's rows. Debezium's own messages, of
  a table with a column of every type, land through the engine too. A
  custom source's topic of 3 partitions lands only what came after it
  joined, stops at a message that breaks the rules until it is skipped,
  and stops at another topic's schema; a resync rebuilds it from the same
  place, past the skips.
- **On kind** (`hack/snowflake-sink-test.sh`, in the destinations suite):
  the sink reaches Snowflake over the internet, as on EKS. A destination of a
  source of the demo customer, set up with the setup SQL in a schema of
  its own (`cmd/snowflakesql`), lands the stand-in database's tables,
  their snapshot's repeats included, then inserts, updates and deletes,
  each warehouse table ending equal to its Postgres table. The sink's
  metrics and its group's lag reach VictoriaMetrics, the customer cannot
  reach its group, and deleting the destination removes all of the sink.
  Without the test account in the environment or `.env`, it skips.
- **Exactly once, through failures** (`hack/snowflake-exactly-once-test.sh`,
  `just snowflake-exactly-once-test`, in the destinations suite): a writer
  in the stand-in database inserts, updates and deletes rows of two tables
  throughout, in small transactions, from before the source's snapshot on,
  deleting rows and inserting some of them again, while the destination
  switches between batch and streaming five times. Meanwhile the sink is
  killed outright twice, once while a batch loads and once while one
  commits inside its transaction, each confirmed by Snowflake's query
  history; the Kafka Connect worker and then the customer's broker crash,
  each until the source's changes reach Kafka again; and
  Snowflake refuses the sink's connections for a minute. Snowflake goes on
  with a transaction whose sink was killed, so the sink that starts again
  must find it committed rather than merge its batch twice; and the
  Snowflake driver tries refused requests again for minutes, so a minute's
  refusal slows the catch-ups without failing them. Once the writer stops,
  each warehouse table must equal its source table row by row, hold no row
  twice, and mark deleted every row deleted while the source streamed and no
  row Postgres kept.
- **What streaming promises** (`hack/snowflake-streaming-test.sh`,
  `just snowflake-streaming-test`, in the destinations suite): under a
  change a second in each of 5 tables for 5 minutes, 3 in CI, a query every
  2 seconds sees every change within 60 seconds of its commit in Postgres; with
  nothing new, Snowflake's query history holds no statement of the
  destination for 2 minutes; and a table that stops leaves the others
  landing, and goes on once an admin has the destination checked.
  By hand, `BACKLOG=1` has it catch up with 2 million rows of 4 more tables
  with the sink's memory under 850 MiB, and `ALERTS=1` has
  `SnowflakeStreamBehind` fire within 3 minutes of a change that does not
  land, with the sink gone, with the source unable to read its database and
  with Kafka Connect gone, and stay silent as the sink restarts and the
  source is paused.
- **Row counts** (`hack/snowflake-row-count-test.sh`,
  `just snowflake-row-count-test`, in the destinations suite): while two
  writers add, change and delete rows, one of them in transactions held open
  for 2 seconds, tables with integer, UUID, German text and two-column keys
  match each time they are checked, without one count that differs at first.
  A row deleted by hand in Snowflake, and one added, are each found with the
  right number, the one range of keys that holds them and a saved copy, and
  both alerts fire, since the same moment, until a resync ends them. A
  partition dropped, detached, attached and truncated each give a known
  difference without an alert, and a row deleted by hand after that alerts.
  A table whose rows a policy hides is not checked, and says which policy to
  add. By hand, `SOAK=60` checks for an hour while the sink, Kafka Connect
  and the broker are killed in turn, half of it streaming and half in
  batches, and fails at one count that differs, and `LOAD=20` counts 20
  million rows while other tables' changes land.
- **A custom source's topics** (`hack/snowflake-custom-sink-test.sh`, in
  the destinations suite): the customer writes a topic of 3 partitions
  before it joins a custom source, then the source's program
  (`cmd/customwriter`) writes keyed Avro messages through the registry
  gateway, of two versions of the value schema on the same keys, and
  deletes. Its table lands only what came after it joined, the older
  version's rows holding the newer field's default, exactly once from the
  3 partitions through a sink killed while a batch loads and again while
  one commits. A message whose key is not Avro, and one of another topic's
  schema, each stop the table at it until skipped as the console does; a
  resync stops at neither. The customer's user cannot add partitions to
  the landed topic, and a topic removed from the source refuses its table,
  its rows kept. Written meanwhile by the customer's own user and added
  back, the topic joins again and its table stops, asking for a resync,
  whose copy waits at a message that breaks the rules until skipped, and
  then holds only what was written since.
- **The destinations suite** (`just e2e destinations`) runs all five on a kind
  cluster of its own in CI, for the changes that can change their results
  (`hack/ci-changes.sh`), on pull requests and pushes to main alike, and in
  CI's weekly run of every job, as it uses the test account's capped
  credits; without the test account, as in pull requests from forks, it
  skips with a notice, and while the variable `SNOWFLAKE_TESTS` is off, as
  when the month's credits are used up (README.md, Snowflake), it does not
  run.

What the destinations suite takes, measured on kind in December 2026:

| Test | Time | Warehouse awake | Credits, extra small |
|---|---|---|---|
| `hack/snowflake-sink-test.sh` | about 17 minutes | about 15 minutes | about 0.25 |
| `hack/snowflake-exactly-once-test.sh` | 8 to 10 minutes | 6 to 8 minutes | about 0.1 to 0.15 |
| `hack/snowflake-streaming-test.sh`, 3 minutes of steady load | about 11 minutes | about 6 minutes | about 0.1 |
| `hack/snowflake-row-count-test.sh` | about 13 minutes | about 9 minutes | about 0.15 |
| `hack/snowflake-custom-sink-test.sh` | about 7 minutes | about 7 minutes | about 0.1 |
| The suite, after `just dev-up` | about 60 minutes | about 45 minutes | about 0.75 |

The suite's figures come from a run with 5 minutes of steady load, 49
minutes long and 37 awake by Snowflake's query history, less the 2 minutes CI
leaves out, and from the row count test's own, which came later. The destinations that keep a pace catch up every minute, faster
than the console offers, which keeps the warehouse awake from their first
catch-up to their deletion; the exactly-once, streaming and row count tests print how
long theirs kept it awake. Of the 60
commits to main in the four weeks to 5 December 2026, 23 would have run the
suite, most of them building the destination: about 17 credits a month from
pushes to main, besides the pull requests' runs, a weekly run of every job
(about 3 credits a month) and the Go tests', against the test account's
100. That is why the suite, the Go tests and the console's destination test
run only for the changes that need them (`hack/ci-changes.sh`): the
console's test may land a source whenever the suite runs, when the console
runs too, and does when the test itself changes or the console's API of
sources, through which it adds its source, neither of which runs the suite.

## Steps

Each step is an issue in the milestone and a pull request with its tests:

1. [CHA-89](https://linear.app/personal-rp501/issue/CHA-89): this design, and a spike of the parts no one has run yet
2. [CHA-90](https://linear.app/personal-rp501/issue/CHA-90): the Snowflake test account
3. [CHA-91](https://linear.app/personal-rp501/issue/CHA-91): naming, setup SQL, the type mapping and checks (`internal/snowflake`)
4. [CHA-92](https://linear.app/personal-rp501/issue/CHA-92): the `SnowflakeDestination` resource
5. [CHA-93](https://linear.app/personal-rp501/issue/CHA-93): the sink engine, merging each table exactly once
6. [CHA-94](https://linear.app/personal-rp501/issue/CHA-94): creating and changing warehouse tables as sources change
7. [CHA-95](https://linear.app/personal-rp501/issue/CHA-95): the sink's runtime from the template
8. [CHA-96](https://linear.app/personal-rp501/issue/CHA-96): the console's API
9. [CHA-97](https://linear.app/personal-rp501/issue/CHA-97): the console's pages and the customer docs
10. [CHA-98](https://linear.app/personal-rp501/issue/CHA-98): monitoring, alerts and the runbook
11. [CHA-99](https://linear.app/personal-rp501/issue/CHA-99): resyncing a table, which starting a table uses too
12. [CHA-100](https://linear.app/personal-rp501/issue/CHA-100): exactly-once results proven end to end, through failures
13. [CHA-101](https://linear.app/personal-rp501/issue/CHA-101): the pipeline from source table to warehouse table on the topology map
