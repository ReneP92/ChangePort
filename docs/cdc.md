# Postgres CDC source

A customer connects their Postgres database in the console and picks tables.
Each table then streams into a topic of its own over logical replication (the
write-ahead log), starting with a snapshot of the rows already there. This is
the source half of change data capture. Delivering the tables on to a
warehouse is the destination half, starting with Snowflake
([snowflake.md](snowflake.md)).

It is tracked in the
[Postgres CDC source milestone](https://linear.app/personal-rp501/project/changeport-a238aca671f4),
pulled forward from Phase 7. This document is the design; the decisions behind
it are in [PROJECT_PLAN.md](PROJECT_PLAN.md).

## What the customer does

1. **Connect:** enters the database's host, port, database name and TLS
   settings. The console checks that it can reach the database and that the
   certificate is valid.
2. **Run our first SQL:** creates a replication user for Changeport with a
   password the console generated. The console shows the exact SQL for the
   customer's provider (RDS and Aurora, Cloud SQL, Azure, Supabase, Neon, or
   plain Postgres), with the steps outside SQL before it, and lists the
   outbound IP addresses to allowlist. On Neon, the role is created in Neon's
   console instead, and the customer enters the password Neon shows.
3. **Pick tables:** chooses the tables to sync. Tables without a primary key
   of integers, numeric, text, uuid or date columns are listed but cannot be
   picked, with
   the reason.
4. **Run our second SQL:** grants read access to those tables and creates a
   publication for them.
5. **Verify and start:** the console checks everything below, then starts
   the source. Each table gets the topic `<source>.<schema>.<table>`. The
   existing rows arrive first, then every insert, update, delete and
   truncate as it happens.

Messages are Avro. Their schemas live in the customer's schema registry at
`https://registry.<customer>.<domain>`, which takes the customer's Kafka
credentials, so the `client.properties` from the console covers both.

## Requirements on the customer's database

- PostgreSQL 14 or newer.
- `wal_level = logical`.
- Reachable from the internet on its port from Changeport's outbound IP
  addresses, over TLS with a certificate the client can verify
  (`verify-full`, or `verify-ca` with the customer's CA).
- A free replication slot and WAL sender (`max_replication_slots`,
  `max_wal_senders`).
- `max_slot_wal_keep_size` set, strongly recommended. It caps how much WAL a
  slot can hold back if the source stops reading, so a stuck source can never
  fill the database's disk.

## How it runs

Everything a customer's sources need is rendered from the one template
(`internal/provisioning/templates/customer-cluster.yaml.tmpl`) into the
customer's namespace. It exists only while the customer has a source:

- with a source of either kind, Postgres or custom
  ([custom-sources.md](custom-sources.md)): the KafkaUser
  `changeport-registry`, the registry's Deployment and Service
  `changeport-registry`, its gateway `changeport-registry-gateway`, and,
  with a destination, the Snowflake sink `changeport-sink`;
- with a Postgres source only: the KafkaUser `changeport-connect` and the
  KafkaConnect `changeport-connect`;
- a NetworkPolicy for each of them.

These objects are labelled `changeport.io/part: cdc`. Each custom source's
KafkaUser `source-<name>`, and `changeport-sources`, the custom source
controller's, are labelled `changeport.io/part: custom-source`. Once the
template no longer renders an object of either part, the provisioner
deletes it; no other object of the template is pruned.

The Customer controller watches both kinds of source, so adding the first
one or removing the last reconciles the Customer. Its `CDCReady` condition says
whether the runtime runs, or what it waits for. `Ready` does not include it,
so it keeps meaning that clients can connect.

The platforms name the Connect image and the registry image, and the
profiles size them. On EKS with dedicated nodes, the NodePool gets one more
node for them. A platform without a Connect image, such as EKS until the
image is first published, runs no sources, and `CDCReady` says so.

### Sources

A namespaced `PostgresSource` resource in `customer-<id>` describes each
source (`api/v1alpha1/postgressource_types.go`). Its name is the topic prefix,
following the same rules as `internal/cdc`: at most 40 lowercase letters,
digits and dashes, not starting with a reserved prefix.

- **Spec:**
  - `id`: the 6 characters that make the source's role, publication and slot
    names unique. The console chooses it, and it cannot change;
  - `provider`;
  - `connection`:
    - `host`, `port` (5432 by default), and `database`, which cannot
      change;
    - `passwordSecret`, the Secret the console wrote the password into.
      Naming another one gives the role a new password;
    - `tls`: `verify-full` (the default) or `verify-ca`, which needs `ca`;
  - `tables`, from 1 to 200, each once;
  - `retentionMs`: one of the topic presets from 1 hour to 30 days, 7 days by
    default;
  - `state`: `Running` (the default) or `Stopped`.
- **Status:**
  - `phase`: Pending, Snapshotting, Streaming, Stopped, Failed or Deleting;
  - `passwordSecret`, the Secret whose password the source uses;
  - `slot`: whether it is active, the WAL it retains, its `wal_status` and
    `safe_wal_size`;
  - `tables`: each table's topic and snapshot state, as rows copied of
    estimated;
  - conditions.

A test keeps the resource's limits equal to `internal/cdc`'s and the topic
presets, and envtest tests check its validation.

The provisioning controller renders the runtime and a `KafkaConnector` per
source, named `<source>-<id>`. Kafka Connect keeps offsets by connector
name, so a new source with an old one's name never resumes from the old one's
position. A second controller, for sources, does everything else: credentials,
snapshots, slot monitoring, status, and dropping the slot when a source is
deleted. The `Customer` gets a `CDCReady` condition, which `Ready` does not
include, so `Ready` keeps meaning that clients can connect.

### Kafka Connect and Debezium

- **The worker:** one Kafka Connect worker per customer, `changeport-connect`,
  run by Strimzi.
  - It is placed on the customer's dedicated nodes, but never on a broker's
    node.
  - It connects as the mTLS user `changeport-connect`. That user may create
    and write each source's topics and use Connect's own topics
    (`changeport.connect.*`) and the sources' signal, notification and
    heartbeat topics (`changeport.cdc.*`), but never read the customer's
    topics.
  - Its NetworkPolicy lets it reach only DNS, the brokers, the registry,
    the Kubernetes API server and the internet. It can't reach private
    address ranges or the metadata service, so a source's host can never
    point it inside the platform.
    - Strimzi's config provider reads the worker's certificates from the
      API server. The provisioner looks up the server's addresses in the
      `kubernetes` Service's EndpointSlice, and allows only those.
    - On kind it may also reach the namespace `source-postgres`.
- **Exactly once:** the worker runs with Kafka Connect's exactly-once
  support for source connectors (KIP-618,
  `exactly.once.source.support: enabled`), and each connector requires it
  (`exactly.once.support: required`, `transaction.boundary: poll`).
  - Each task writes the records of a poll and their offsets, the
    position in the database's log, in one Kafka transaction, so a task
    that crashes and restarts goes on from the last poll it committed,
    and no change is repeated or skipped. The notifications of a
    snapshot's progress are records of the task too, in the same
    transactions.
  - Each task's transactional ID is `changeport.connect-<connector>-<task>`,
    and the leader's `connect-cluster-changeport.connect`, as Kafka Connect
    names them after the worker's group. The worker's user may write those
    transactional IDs and no others, and the leader fences a task's older
    instances through them.
  - Consumers must read `read_committed`: the source controller reads the
    notifications so, up to the last stable offset, stepping over the
    transactions' markers, and the console's topic tail too.
  - The console shows the task, on a topic's Producers card, as the
    Postgres source it belongs to (`cdc.SourceOfTransactionalID`), and
    names its source in the diagnoses of open and hanging transactions.
  - Each transaction ends with a marker at the end of the topic, which
    consumers committing the offset after their last message stop short
    of. The agent tells those markers from messages, so such consumers
    show no lag ([metrics-labels.md](metrics-labels.md)).
  - The customer's user may use any transactional ID but the worker's,
    which would fence it.
  - New workers start with it enabled, without KIP-618's `preparing` step:
    no worker ran without it outside kind. A kind worker gets it once the
    provisioner re-renders it, which restarts the worker.
- **One worker, no rebalance delay:** a customer's Connect runs one worker.
  When it can't reach its group's coordinator for 3 seconds, as while the
  broker restarts, it gives up its connectors and tasks and rejoins as a
  new member. The group would then hold the lost ones back for their old
  member to return, 5 minutes by default; with one worker none returns,
  so the worker sets `scheduled.rebalance.max.delay.ms: 0` and gets them
  back at once. Found on kind, where about one broker crash in twelve left
  a source unassigned for minutes.
- **The customer's user:** it may do everything on the customer's cluster
  but touch the platform's or change a source's topics.
  - It is denied every topic and group starting `changeport.`: Kafka
    Connect's topics and group, which hold every source's offsets and
    tasks, the registry's, which hold the schemas, and the sources' signals,
    notifications and heartbeats. Customers reach what they need of them
    through the console and the registry gateway.
  - It reads a source's topics but may not write, create, delete or
    reconfigure them under the source's prefix `<source>.` while the source
    keeps them. Once the source is gone they are the customer's. Between
    the console's check that no topic is under the prefix and the deny
    rule's taking effect lie a few seconds, in which a topic the customer
    creates there becomes the source's to keep.
  - It reads Kafka's own topics (`__`), such as tiered storage's
    `__remote_log_metadata`, as monitoring tools do, but may not change
    them.
  - Names Kafka's tools use, such as `_schemas` or `connect-configs`, stay
    the customer's, for a registry or a Connect of their own.
  - `hack/cdc-test.sh` checks these denials as the customer's own client
    would hit them.
- **The image:** `images/connect`, Strimzi's Kafka image with the Debezium
  Postgres connector and Apicurio's Avro converter, pinned and checksummed.
- **Replication:** with `pgoutput`.
  - The publication is the one the customer created.
  - The slot is the connector's own.
  - The role, the publication and the slot share one name,
    `changeport_<source>_<id>`, with the source's dashes as underscores. The
    ID is 6 random characters chosen when the source is created, so two
    sources never share a slot, even with the same name.
- **Snapshots:** read-only incremental snapshots.
  - Tables are copied in chunks while changes keep streaming.
  - Snapshots take no locks and write nothing to the customer's database.
  - They resume where they stopped, and do not hold a transaction open long
    enough to hold back vacuum.
  - Snapshot requests and progress travel through Kafka topics, one pair
    per source: `changeport.cdc.signals.<source>` and
    `changeport.cdc.notifications.<source>`.
    - The template creates them as KafkaTopics.
    - They say `remote.storage.enable: "true"`, so the Topic Operator agrees
      with the Kafka agent, which tiers every topic it can.
  - The source controller asks for each table's snapshot once, one table at
    a time: when one table of a snapshot fails, Debezium drops the rest.
    - It waits until the connector runs with the table, and the database
      checks pass for it: the publication has it, and the role may read it.
      Until then the table waits, and its status says why.
    - Debezium copies a table once per signal, even a signal sent before a
      restart. So the controller sends a table's signal once: it first
      writes the table's status as Running and signalled (`signalledAt`),
      and sends the signal only if that write succeeds. It also remembers
      the signal for ten minutes, as the status it reads next can lag its
      write. A send that fails is a lost signal, which asking again covers.
    - A signal Debezium does not answer with a notification about the table
      within five minutes was lost: Debezium reads signals every five
      seconds and answers at once. The controller then asks again, and the
      table's status says so meanwhile. Asking twice is safe, as rows
      arrive at least once. It asks again only after reading the
      notifications in the same pass: were the registry or Kafka failing,
      the answer might be there unread, and a second scan's end could be
      taken for the first's. It reads them while any table is Running or
      signalled, and `signalledAt` is cleared once the scan completes or is
      aborted. After asking again (`askedAgain`), the first signal may have
      been late rather than lost, and start a second scan once the first
      ends: the table then stays signalled for five minutes after its scan
      ends, with the notifications read, by when such a scan would have
      started.
    - Debezium 3.7 loses a signal so now and then as it starts a table
      after another. A heartbeat on the streaming thread races the signal's
      thread over the snapshot's window, and the task fails with a
      `ConcurrentModificationException`
      ([debezium/dbz#1330](https://github.com/debezium/dbz/issues/1330)).
      - Strimzi restarts the failed task within two minutes.
      - Had Debezium announced the snapshot, the announcement carried the
        snapshot in the task's offsets, which Kafka Connect commits even
        for a failed task, and the restarted task resumes it.
      - Otherwise the signal is lost, unanswered, and the controller asks
        again five minutes after it first asked.
      - A heartbeat every 10 seconds rather than 60 gives the race more
        chances. Measured on kind, adding three tables of 3,000 rows at a
        time, 45 of 45 copies finished at either interval, without an
        exception, in 95 to 135 seconds a round at 60 seconds and 83 to 135
        at 10. That few copies rules out frequent losses, not rare ones.
    - Both threads starting on a table can end its copy instead: Debezium
      skips the table with a `NullPointerException`, seen in December 2026
      on kind, and notifies it as `SQL_EXCEPTION`, as it does whatever
      breaks a scan. The controller asks for such a table again after the
      database checks, and says the copy failed after the third time
      (`failedScans`).
      - The connector's task keeps the rows it had read, and would send
        them with the next scan's: a row deleted meanwhile would come back
        after its delete, and another table's scan would write them to its
        own topic. So the controller first has Strimzi restart the task
        (`strimzi.io/restart-task`, `taskRestart`), which then has none,
        and sends no signal until it has.
      - The restarted task may resume the failed scan by itself, so the
        table stays signalled for five minutes after its scan ends, as
        after asking again (`askedAgain`).
    - It follows the progress in the notification topic, decoding the
      notifications' Avro with their schemas from the registry.
    - Each table's status shows its snapshot, Pending, Running, Verifying,
      Done or Failed, and the rows copied of its rows when the snapshot started.
    - The status keeps how far the notifications were read together with
      the states they set, so none counts twice.
  - Snapshot rows arrive at least once, unlike changes. While transactions
    commit during a read-only snapshot, Debezium reads the current chunk
    again, so a row may arrive twice. Consumers that upsert by key, as a
    warehouse sink does, see each row once; the status counts the table's
    rows, not reads.
  - While a table is being copied, the source is `Snapshotting`. Changes
    stream meanwhile, so `Ready` stays True.
  - **Copying a table again for a Snowflake destination's resync**
    (snowflake.md, Resyncing a table): the controller watches the source's
    destinations, and a table whose resync attempt is copying asks for a
    new scan of it, with the attempt's key `<destination>/<attempt>`. A
    table's `resyncs` are the keys its current or last scan serves.
    - A key joins only a scan never signalled, as a scan signalled may have
      copied rows before the attempt started, and Debezium's notifications
      carry random IDs that cannot say which signal a scan answers.
      Otherwise it waits, and once the table's scan is Done or Failed and
      the attempts it served have ended, as their sinks must see it done,
      the table is Pending again for the keys that waited. A destination
      that stops while its attempt copies holds the others' up until it
      runs again.
    - Keys no destination has copying any more are dropped.
    - A scan for a resync is no first copy: the source's other destinations
      merge its rows as changes, rather than showing their tables as
      loading.
  - **Adding a table:** the connector restarts with it, and only the new
    table is copied.
  - **Removing a table:** it stops streaming, and its topic stays, as an
    ordinary topic.
- **Heartbeat:** every 10 seconds, a transactional logical message with no table
  (`pg_logical_emit_message(true, 'changeport-heartbeat', '')`). It lets the
  slot advance when the published tables are idle while the rest of the
  database is busy.
  - The slot confirms a change only at the next heartbeat, a few seconds
    after it, so how often the source beats decides how soon the source
    controller can tell that it stopped reading.
  - Every role may call the function, so the replication role needs no grant
    for it.
  - Debezium drops the messages (`message.prefix.exclude.list`), so they never
    become events.
  - Its heartbeats go to the topic `changeport.cdc.heartbeat.<source>`, a
    `KafkaTopic` of the template like the source's signals and
    notifications, so it goes with the source. Connect created it by itself
    before, and left it behind.
- **Topics:**
  - one partition per table, keyed by primary key;
  - replicated and tiered like every topic;
  - the source's retention;
  - a deleted row becomes a tombstone;
  - a truncate is an event of its own (`op` `t`), without a key, which
    Debezium would skip but for `skipped.operations: none`: a Snowflake
    destination marks the table's rows deleted at it (snowflake.md).

### Numbers that cannot be written

Postgres's `numeric` holds `NaN` and, from Postgres 14 and without a
precision, `Infinity` and `-Infinity`. Kafka Connect's decimals do not, and Debezium has no setting for
them. Left alone (CHA-146, seen on Debezium 3.7.0):

- in a primary key or a `NOT NULL` column, the connector's task fails, and
  fails again on the same change after every restart, so the whole source
  stops for good while its slot keeps WAL;
- in a column with a default, the default lands in its place;
- in an array, the whole array is null;
- a table that has one in its key already cannot be copied.

So each connector has two classes of ours (`images/connect/numerics`), which
only work together:

- **`NumericConverter`**, a Debezium converter, takes over `numeric` and
  `numeric[]` columns. It gives them Debezium's own schemas and values, and
  for the three numbers a marker, as a converter cannot tell whether a column
  is in the key.
- **`UnwritableNumerics`**, a transform that runs before the message is
  written, takes the markers out. A row with one in its key is dropped, with
  its deletes and tombstones. In any other column it writes null. A column
  that may not be null becomes nullable, without a default, in that table's
  schema and until the task starts again; the source controller notes it like a
  `DROP NOT NULL` ([Schema changes](#schema-changes)). Other tables' messages
  pass untouched, with the schemas they had.

A marker that got past the transform would fail the task rather than be
written. It also equals no number: Debezium holds each chunk of a copy by key,
so a marker that equalled 0 would take the place of the row 0, which would
then be dropped with it.

**Telling the customer:** the transform keeps when a row last arrived with one
in each column as a metric, `changeport_source_unwritable_numeric_timestamp_seconds`. The
source's page lists the last 7 days', and `PostgresSourceNumbersLeftOut`
alerts for a day. Row counts leave out the rows that were left out, so that
they still find any other lost row (snowflake.md, Row counts).

### Large values that Postgres does not send

Postgres stores a value above about 2 kB apart from its row, and does not send
it again with an update that leaves it as it was. Debezium 3.7.0 got this wrong
in two ways, both seen on kind:

- **It has a placeholder for some types only** (CHA-149). Long texts, JSON,
  `bytea` and some arrays arrive as `__debezium_unavailable_value` or its bytes.
  Most other arrays, bit strings, very large `numeric`s, `path`s and `polygon`s
  arrived as null, which a consumer can't tell from a null in Postgres. In a
  `NOT NULL` column they stopped the source for good.
- **A copy could lose them** (CHA-150, debezium/dbz#3362). While a batch of a
  table is copied, Debezium drops a copied row when an update of the same row
  arrives, as the update is newer. But the update lacks the large value, so it
  never reached the topic. Debezium ends a batch early only if it can tell that
  no older transaction is still open. So one long transaction anywhere in the
  database, with ordinary updates beside it, lost the values of every row they
  touched: 200 of 200 in a test. Without one, it was 1 of 60,000.

**The patch:** `images/connect/debezium/unavailable-values.patch` changes six
of Debezium's classes, and the image's build replaces them in Debezium's
archives. With it:

- an update names the columns whose values Postgres did not send in a header,
  `__debezium.unavailable.after`, a JSON array of field names. Debezium plans
  the same header (debezium/dbz#3052);
- where Debezium has no placeholder, such a column is null, or in a `NOT NULL`
  column its default or an empty value, rather than stopping the source;
- an update that replaces a copied row takes the values it lacks from that row
  and names none. The row may have been read after a later change of such a
  value, whose own message then follows;
- a batch whose table's columns change before it is sent is read again. Debezium
  would read its rows by the new columns' positions and mix their values up.
  Only that batch is read again, also after a restart, when Debezium no longer
  knows which row it sent last.

The connector's `driver.prepareThreshold: 0` belongs with this. The JDBC driver
otherwise prepares a copy's query on the server from the sixth batch on. Once
the table's columns change, Postgres refuses it ("cached plan must not change
result type"), and Debezium ends the table's copy.

**Not covered:** an update that changes a row's primary key arrives as a
delete of the old key and an insert of the new one. The insert names the large
values that Postgres did not send, but the row that has them is under the old
key, which the sink does not look up, so they are null in the warehouse. If
the new key belonged to a row deleted before, they are that row's.

While an older transaction stays open and no synced table changes, a copy can
pause: Debezium then sends a batch only after a commit with the very next
transaction ID, which the heartbeat misses if anything else in the database takes
it. The next change, or the end of that transaction, lets it go on.

The sink goes by the header alone (snowflake.md, Unchanged large values).
Customers' own consumers need it too, which the site's page on reading topics
says.

**Other ways:** `REPLICA IDENTITY FULL` sends every value, but doubles the size
of each update and needs the customer to change every table; a row of 1.4 MB
then passed the topic's limit and stopped its source. Debezium's open pull
requests (#8438, #8685) do not cover the types without a placeholder in a copy.
A patch has to be carried over at each upgrade, which the build enforces, as it
fails if the patch does not apply ([runbook.md](runbook.md#upgrading-debezium)).

### Nulls in columns with a default

Kafka Connect's records give a column's default in place of its null, and
Apicurio's converter writes what they give. So a null in a nullable column with
a default arrived as the default, copied or streamed (CHA-148, seen on
Apicurio 3.3.3). The converter has a switch against it,
`ignoreDefaultForNullables`, but no setting for that switch.

A transform of ours, `ExplicitNulls` (`images/connect/nulls`), runs last and
gives the converter rows whose nulls are nulls. The schemas keep their defaults,
so nothing changes for consumers but the values. It leaves two things as they
are:

- Debezium's own fields, such as `source.snapshot`, which is missing from a
  streamed change and is written as its default, `false`;
- `NOT NULL` columns, in which a value that Debezium does not have is still
  written as the default, as a null would stop the source.

A row that arrived with a default before stays so until it changes. A resync of
its table copies it again with its nulls (snowflake.md).

### Hanging transactions

A transaction hangs when a partition it wrote to never gets the marker that
ends it, while its coordinator has it ended. On kind, about one round in
thirty of crashing the Connect worker and then the broker under a busy
source left one: the coordinator recorded the task's transaction
committed, but neither the offsets topic's partition nor the source's
topic got its commit marker. Kafka never ends such a transaction by itself
(KIP-664), and it blocks for good:

- Kafka Connect reads its offsets topic to the end before it starts any
  connector, up to an end offset it takes regardless of transactions, with
  a read_committed consumer, which never gets past the hanging
  transaction. The worker never starts, and every source of the customer
  stays Pending, new ones too.
- read_committed consumers of the source's topic, the Snowflake sink and
  the console's tail among them, read nothing past it.

**The transactions controller** (`internal/controller/transactions.go`)
ends them. Every 30 seconds, for each customer with Postgres sources, it
describes the producers of every topic Kafka Connect writes: its own, the
`changeport.cdc.` ones and the sources'. It asks the coordinators about each
transaction open there, as `kafka-transactions.sh find-hanging` does.

- **When it hangs:** a transaction counts as hanging when it has been
  seen open on a partition from the same offset for longer than it may
  last, plus a minute, and its coordinator does not write markers to that
  partition. It may last its producer's timeout as the coordinator has it,
  a minute for Connect's tasks, or the brokers' 15-minute maximum when no
  coordinator knows the producer. It measures with its own clock, not the
  producer's timestamps.
- **How it ends it:** it writes the partition the marker the coordinator
  would have. With transaction version 2, which Kafka 4 brokers and clients
  use, a coordinator bumps the producer's epoch as a transaction ends, so
  its state at the next epoch, CompleteCommit or CompleteAbort, is how the
  transaction ended, and the marker commits or aborts it alike. A
  transaction's records and its offsets then land together, as exactly-once
  delivery needs. Only Connect's tasks write these topics, with Kafka 4's
  clients, which use version 2 once the cluster has finalized it; the
  controller reads the cluster's finalized `transaction.version` each
  look, and below 2 takes no outcome as known.
- **When how it ended is unknown,** as when the worker started and fenced
  the task's producer since, it aborts the transaction on Connect's own
  topics and the sources' heartbeats, as `kafka-transactions.sh abort`
  does: on the offsets topic, the task then writes those records again, at
  worst once more. On a source's topic or notifications it leaves the
  transaction to an operator: aborting one its coordinator committed would
  drop records whose offsets the offsets topic keeps, so the source would
  skip them, or the notification that says a table's snapshot completed. It ends Connect's own topics last, and none
  while another partition's marker failed, so that the worker cannot start
  and fence the producer before the other partitions have their outcome.
- **Only when a coordinator answers:** a producer no coordinator lists may
  have one that did not answer, or a coordinator that lost it, so it
  leaves that transaction to an operator too, once it has been open for
  longer than any transaction may last. It describes the partition's
  producers again just before a marker, and writes nothing if the
  transaction ended meanwhile.
- **Its user,** `changeport-transactions`, may describe and read the topics
  Kafka Connect writes, which Kafka asks of describing their producers,
  and describe Connect's transactional IDs. Writing markers takes
  `ClusterAction`, which Kafka grants for every partition: the controller
  writes them only to the topics above. It fetches no message.
- **What it records:** each transaction it ends goes on the timeline
  ([timeline.md](timeline.md)) and counts in
  `changeport_transactions_ended_total`, which warns the operators, as a
  lost marker is a Kafka bug or a lost write worth finding. One it cannot
  end, or leaves to them, pages them, counted in
  `changeport_transactions_hanging`
  ([runbook.md](runbook.md#a-hanging-transaction)). It looks again every 30
  seconds after errors too, and dates its first look at a customer, so
  that `KafkaConnectTransactionsUnchecked` fires for one it never reads.
- Hanging transactions on the customer's own topics stay the console's
  diagnosis ([diagnosis.md](diagnosis.md)), which an operator ends by hand.

### Schema registry

- **Registry:** Apicurio Registry 3, one per customer, keeping its schemas in
  the customer's Kafka in three topics, `changeport.registry.journal`,
  `.snapshots` and `.events`. It connects over mTLS as `changeport-registry`.
  - That user may use only topics and consumer groups starting with
    `changeport.registry.`.
  - Its NetworkPolicy lets only the Connect worker reach it, and lets it
    reach only DNS and the brokers.
- **Message format:** the converter writes Confluent's wire format, so
  standard Avro deserializers read the topics.
- **Time limits:** a task asks the registry for a schema's ID before it
  writes the schema's first message, and again every 30 seconds while it
  writes more, so a registry that is gone for a minute fails every source
  that streams, until it is back. Apicurio's converter would wait for
  the answer without a limit and has no setting for one
  ([Apicurio's issue](https://github.com/Apicurio/apicurio-registry/issues/10822)),
  so a lost answer, as when the registry's node dies, would stop the source
  for good while Kafka Connect and the console say that it streams. The
  connectors therefore use a resolver of our own
  (`images/connect/registry-client`,
  `apicurio.registry.schema-resolver`).
  - It gives up on a connection after 5 seconds and on an answer after 10,
    and asks again for 45 seconds. Then the task fails, and Strimzi
    restarts it.
  - `just connect-image-test` runs the converter against a registry that
    leaves requests unanswered.
- **Access:** customers reach the registry through the registry gateway
  (`cmd/registry-gateway`, `images/registry-gateway`), one per customer with
  sources, at `https://registry.<customer>.<domain>`.
  - It serves the registry's Confluent-compatible API at its root, so a
    Confluent client's `schema.registry.url` is that address. Only that
    API's parts clients use are served (`subjects`, `schemas`, `config`,
    `mode`, `compatibility`, `contexts`); the registry's native API and the
    rest answer 404. A path with a dot or empty segment, escaped or not, is
    refused with 400 rather than resolved, and the registry gets the path
    rebuilt from the segments the rules below saw, each escaped anew, so
    that it serves the path they decided on: a `;`, which Apicurio would
    take as the start of parameters and drop, stays part of a subject.
    Apicurio refuses dot and empty segments too, but the rules don't rest on
    it (CHA-104). Only the API's methods are served, by their exact names, as
    Apicurio takes `post` for POST: any other answers 405.
  - TLS uses the cluster's wildcard certificate, which it reloads when
    cert-manager renews it. It has its own load balancer, which keeps
    clients' addresses.
  - It takes the customer's Kafka user and password (basic auth), and each
    custom source's ([custom-sources.md](custom-sources.md#the-gateway)),
    compared as digests in constant time. A password is read from its
    user's Secret, mounted in the pod, for every check, so a new one takes
    effect once the kubelet updates the mount, within about a minute. A
    custom source's Secret is mounted as optional: until Strimzi writes it,
    the source's user cannot sign in, and the gateway still starts.
  - After ten failures within five minutes, a client address is refused by
    that replica for the rest of those five minutes, even with the right
    password. Each replica counts in memory, and the load balancer sends a
    client's connections to either, so an address gets at most twenty
    wrong guesses checked in five minutes, which against Strimzi's
    32-character passwords changes nothing. Keeping a client on one
    replica (session affinity) held new connections to a stopping replica
    through a roll on kind: 2 of 51 requests got no answer, against none of
    157 without it.
  - It refuses changing the schemas of the customer's sources: their new
    versions, deletions, compatibility and mode. It also refuses the
    registry's global compatibility and mode. Reading, looking schemas up
    and checking their compatibility stay open.
  - What each user may change:
    - `admin` registers any subject but a Postgres source's or the
      platform's, and changes the config of and deletes any subject but a
      source's of either kind or the platform's.
    - A custom source's user registers only `<topic>-key` and
      `<topic>-value` of its own topics, and changes nothing else. A record
      name subject, such as `com.acme.Order`, is refused with a message
      naming the topic name strategy.
    - Nobody registers a new version of a custom source topic's key
      ([custom-sources.md](custom-sources.md#the-registry)): 409.
  - It runs two replicas, rolled a new one at a time, with a disruption
    budget of one, on different nodes where the cluster has them, so that
    a roll, which every new source brings, drops no registration:
    - An old replica goes 10 seconds after a new one is ready
      (`minReadySeconds`), so that the load balancer has found the new
      one's node before it loses the old one's.
    - Asked to stop, it serves for 20 seconds more, closing each connection
      after its answer. A node whose last replica stops still sends
      connections to those stopping there that are ready, and drops them
      when none is. So it stays ready for the first 10 seconds, while the
      load balancer leaves the node, and fails its readiness (`/readyz`) for
      the last 10, so that the node has left it by the time it is gone.
    - Only kind has shown these times are enough; an NLB on EKS may need
      longer to register and to deregister a replica.
  - It passes on no `X-Registry-*` header, with which Apicurio would file a
    subject in a group of the client's choosing, outside the rules.
  - It hides the platform's own subjects (`changeport.*`). It asks the
    registry for the list uncompressed, whatever the client accepts, and
    answers 502 rather than pass on a list it cannot read.
  - A Postgres source's subjects are its topics', `<source>.…-key` and
    `-value`, and its records', whose Avro names have the source's dashes
    as underscores and hold no dash. A subject under the underscored name
    with a dash, such as `shop_db.orders-value`, is a topic's of the
    customer's own.
  - Only the gateway, the Connect worker and the source controller reach the
    registry; the gateway reaches only the registry.
  - A platform without the gateway's image, such as EKS until it is first
    published, runs no gateway.

### Schema changes

When a customer changes a table with `ALTER TABLE`, Debezium registers new
versions of the table's schemas with the first row change after it, as DDL
isn't replicated. Changeport warns about changes that hurt consumers rather
than blocking them (CHA-103).

- **Subjects:** each table has three.
  - `<topic>-value` is the envelope. Through registry references, it refers
    to the row's record, `<prefix>.<schema>.<table>.Value` (with the
    prefix's dashes as underscores), and to Debezium's own
    `io.debezium.connector.postgresql.Source` and `event.block`, which every
    table shares. Each reference pins a version, so a new version of the row
    record makes a new envelope version too. Only a new Connect image
    changes Debezium's records, for every source at once; the runbook's
    [Upgrading Debezium](runbook.md#upgrading-debezium) checks it first.
  - `<topic>-key` holds the key's record inline.
- **Catalog timing:** Debezium reads a table's columns from the catalog when
  it handles a change, not when the change was made. When `ALTER`s follow
  each other closely, a message's schema can already show later ones, so
  changes are classified per version, not per `ALTER`.
- **Compatibility stays `NONE`:** a rule in the registry would make
  Debezium's registration fail and stop the whole source.
- **Classifier:** `internal/cdc/schemachange` compares two versions of a row
  record, or of a key, column by column, for custom sources' topics too
  ([custom-sources.md](custom-sources.md#schema-change-warnings)). It checks both directions with
  Avro's rules, as the registry does, then adds the changes those rules miss.

  | Severity | Changes |
  | --- | --- |
  | Safe | A column added that has a default (a nullable one has null); a nullable column dropped; a decimal's precision grown; `smallint` to `integer`, which Avro writes as an int either way; `text` to `uuid` or `json`, which Debezium writes as the same text; a default changed |
  | Caution | `DROP NOT NULL` and `SET NOT NULL`, which fail a consumer only once a null, or an old null, reaches it; a decimal's precision shrunk |
  | Breaking | Consumers on one of the two versions fail, such as after `integer` to `bigint`, a `NOT NULL` column dropped, or a column added without a default, which older messages lack |
  | Dangerous | Consumers on both versions fail, such as after `bigint` to `text`; what Avro reads without an error now means something else, as its rules ignore what Debezium and logical types say the bytes mean (a decimal's scale changed, so 6.50 read with the old scale is 650.00, and 0.0650 read with the new one, as Java (`hack/cdc-schema-test.sh`) and hamba/avro in Go (`TestDecimalScaleMisreadsBothWays`) read them; `timestamp(3)` to `timestamp(6)`, or `time(3)` to `time(6)`, which Debezium writes in milliseconds and then microseconds; `date` to `timestamp`); a probable rename, which is one column dropped and one of the same type added in one version, and reads as null both ways, or fails both ways for a `NOT NULL` column; any change to the key, which moves a row's changes to another partition |

  Its tests replay a probe on kind (`testdata/probe.json`): thirteen
  `ALTER TABLE`s, each awaited in the topic, with the schemas Debezium
  registered and the registry's own verdicts, which the classifier's match.
- **Detection:** the source controller reads each table's `-value` and
  `-key` versions once a minute, apart from its slot reading
  (`internal/controller/schemachanges.go`), and classifies each version
  after the last it classified against the one before, oldest first. For
  the value it compares the row records the envelopes refer to, with the
  named types they refer to in turn, such as `VariableScaleDecimal`.
  - **Baseline:** its first look at a table only takes the latest
    versions, so a source made before this classifies none of its past. A
    table without versions yet, as before its first message, compares from
    its first.
  - **Debezium's own records:** a version that only changes them refers to
    the same row record, which compares unchanged, so it records nothing.
    They change only when Debezium is upgraded, which is checked before
    release instead (CHA-102).
  - **Status:** each table's `schemaVersions` are the versions it last
    classified, and its `schemaChanges` ten of caution and above, each with
    its part (value or key), its version, its message and its columns'
    changes (the first twenty). A message names the first ten changes and
    the worst five consequences. The source's kept changes stay within 256
    KiB, so its status always fits in one Kubernetes object. Past either
    limit the oldest cautious change goes first, and only then the oldest
    breaking or dangerous one, so those keep alerting; acknowledged ones go
    before either.
  - **Timeline:** every change, safe ones too, is a `schema.changed` event
    with the table and its topic ([timeline.md](timeline.md)), recorded once
    the status holds its version. Its ID names the version and the
    registry's ID of its schema, so a second recording doesn't repeat it,
    and a subject made anew doesn't take an old one's.
  - **Acknowledging:** the console's source page shows each table's
    unacknowledged changes with the consumer groups reading its topic, and
    an org admin acknowledges the ones shown
    (`POST /api/customer/sources/{source}/schema-changes/acknowledge`), which
    sets their `acknowledgedBy` (the admin's Clerk user ID) and
    `acknowledgedAt`. Only the changes the admin saw: one that arrived since
    stays. The console never writes the status, which only the controller
    does: it appends the acknowledgements to the annotation
    `changeport.io/schema-changes-acknowledged`, versioned, so that two
    admins at once don't lose either's (it tries three times), and shows
    them acknowledged at once. The controller moves them into the status,
    then removes the annotation, versioned too, so one added meanwhile waits
    for its next reconcile. At most 200 wait at a time.
  - **A subject made anew**, as with its topic, starts its versions again,
    so the table's kept changes of that part go: they concern a topic that
    is gone, and would share versions with the new one's.
  - **Alert:** `changeport_source_schema_changes_unacknowledged`, with
    `kind="postgres"`, counts the unacknowledged kept changes of each table in the source's spec by severity
    ([metrics-labels.md](metrics-labels.md)), none once the source is being
    deleted, and `PostgresSourceSchemaChangeBreaking`, a customer alert,
    fires for a source with tables that keep a breaking or dangerous one,
    counting them ([alerts.md](alerts.md)). One alert per source, not per
    table, as customers' notifications are grouped by source and worded
    from what their alerts share. It fires at once, as the changes stay
    until acknowledged; customers turn it off on the Alerts page
    (`sourceSchemaChange` of their AlertSettings).
  - **Failures:** a look gives up after 30 seconds, or at the first error
    listing a subject's versions, as the registry is then likely down for
    every table; the source's phase is unaffected, and the tables' versions
    stay as far as they got, to be read on from there next time. A version
    that can never be classified, such as one that doesn't parse, is
    skipped and logged. A subject whose versions went, or start again
    lower, as after its topic was deleted, compares from its first version.
  - **Not seen:** a table whose primary key is dropped after it was added.
    Postgres then refuses its updates and deletes, as the publication
    publishes them and the table has no replica identity, unless it is
    `FULL` or another unique index (`FULL` measured on kind). Its inserts go on, which Debezium, by its docs, writes without a
    key and so registers no new key version (not measured). The customer
    docs say not to.

### The database password

- **The console writes it once:** as an immutable Secret of its own type. An
  admission policy allows the console only that, so it can never read,
  change or delete a Secret.
  - The console creates the source first, then the Secret, which names the
    source as its owner: should anything fail in between, Kubernetes deletes
    the Secret with the source.
  - The policy, `changeport-console-secrets` (`deploy/base/console`), allows
    the console's service account to create Secrets only in a customer's
    namespace, named `postgres-password-`, of type
    `changeport.io/postgres-password`, immutable, and holding only the
    password. RBAC cannot narrow creating by name, so the policy does.
- **The controller keeps it:** the source controller moves the password into
  `changeport-connect-sources`, a Secret only it, the Connect worker and the
  Snowflake sink use, which counts the source's rows
  ([snowflake.md](snowflake.md#row-counts)), then deletes the console's
  copy.
  - The password goes in as `<source>`, and the source's CA as `<source>.ca`.
  - The source's `status.passwordSecret` then names the Secret it came from.
  - Only then does the template render the source's connector.
- **Connect reads it through a config provider:** the worker mounts the
  Secret, and connector configurations hold only a placeholder,
  `${directory:/mnt/sources:<source>}`, never the password.
  - Kubernetes updates a mounted Secret within about a minute, so a new
    source's connector may fail once before its credentials arrive. Strimzi
    restarts it, and the status says what it waits for meanwhile.
- **Rotation:** the console generates a new password and its `ALTER ROLE`
  statement. Once the customer has run it and the console has tested it, the
  new password replaces the old one.
  - The console writes it to a new Secret and names that Secret in the
    source.
  - The connector's configuration carries a version of the credentials, so
    the change restarts it with the new password.

## Keeping the customer's database safe

A replication slot keeps every WAL record its reader has not confirmed. A
source that stops reading makes the database keep WAL until its disk fills.
So:

- **Monitoring:** every 15 seconds, the source controller reads the slot from
  `pg_replication_slots`: whether it is active, the WAL it retains, its
  `wal_status` and `safe_wal_size`. It shows them in the console and exports
  `changeport_source_retained_wal_bytes{tenant,source}` for alerts.
- **Whether the source reads:** with each reading the controller notes where
  the database's WAL ends (`pg_current_wal_lsn()`), and compares the
  positions it noted before with the slot's `confirmed_flush_lsn`
  (`internal/controller/readpositions.go`).
  - A position the source has not confirmed for 20 seconds makes it behind:
    `status.slot.behindSince` is when the WAL ended at the last position it
    confirmed. Every change until then is in Kafka, and changes since may
    not be.
  - `status.slot.recoveredAt` is when it was first seen reading again, after
    it was behind or its slot went unread for over 45 seconds. What was
    counted in Kafka before then says nothing of what it read since.
  - A position that is unconfirmed at the next reading is looked at again 5
    seconds later, so that it shows within 35 seconds of the change.
  - Unlike the source's phase and Debezium's metrics, this also tells of a
    connector that hangs, or cannot connect and retries without end.
  - A restarted controller goes on from the status. A database restored to
    an earlier position, or a new slot, starts over.
- **A setup warning:** the checks warn when `max_slot_wal_keep_size` is
  unlimited.
- **Monitoring and alerts:** the controller exports each slot's retained
  WAL, how much more it may keep, whether it was lost and when it was last
  read, and each source's phase; the Kafka Connect worker exports Debezium's
  lag behind the database and each connector's state
  ([metrics-labels.md](metrics-labels.md#postgres-cdc-sources)). The
  alerting rules in `deploy/base/alerting/rules` watch them, and
  link to the [runbook](runbook.md#a-postgres-source-fails).
- **A lost slot:** Debezium does not fail when the database has invalidated
  its slot: it tries to take it again for half an hour. The controller
  reads the slot itself, and fails the source at once, saying why. The
  runbook recovers it with a new slot and a new copy of every table, which
  the annotation `changeport.io/resnapshot` asks for.
- **Pausing:** `state: Stopped` stops the connector (Strimzi's `stopped`). The
  slot and offsets stay, and the console shows the retained WAL growing
  meanwhile. Running again catches up from where the source stopped.
- **Deleting:** the source's finalizer, `changeport.io/drop-slot`, keeps it
  until its slot is dropped.
  - The template stops rendering its connector, and the provisioner deletes
    the connector.
  - Once the connector has let go of the slot, the source controller drops it
    as the source's role.
  - If the database cannot be reached, the controller keeps trying, and the
    source's status says so, with the SQL to drop the slot. The customer
    confirms once they have run it, which sets the annotation
    `changeport.io/slot-dropped: "true"`.
  - Slots are never dropped any other way.
- **Deprovisioning a customer:** its sources go before its namespace. The
  provisioner deletes the sources, their connectors and their KafkaTopics,
  and deletes the namespace only once they are all gone. Deleting the
  namespace at once would take the credentials each source needs to drop its
  slot, and the Topic Operator that lets the KafkaTopics go, and leave both
  stuck. Meanwhile the Customer's status names what it waits for; a source
  whose database cannot be reached waits for an operator to drop its slot
  and confirm it, as a customer would.
- **A lost slot:** when the database invalidates a slot because it held back
  too much WAL, the source fails, saying so plainly. Recovery is a new slot
  and a new snapshot.

## Setting up a database, per provider

The console's wizard walks the customer through this; the steps outside SQL
are `internal/cdc/sql.go`'s, word for word, and this guide is for whoever
helps a customer through them. Whatever the provider:

- **PostgreSQL 14 or newer**, with logical replication on.
- **`max_slot_wal_keep_size` set**, such as 50 GB, so that a source that
  stops reading cannot fill the database's disk. Without it the checks warn.
- **A free replication slot and WAL sender** per source
  (`max_replication_slots`, `max_wal_senders`).
- **Network:** Changeport connects from fixed addresses, which the console
  shows; the database must be reachable on them, over TLS.
- **TLS:** `verify-full` checks the certificate's authority and host name.
  Without a CA, it trusts the public authorities; databases whose
  certificates come from their provider's own CA need that CA. `verify-ca`
  checks only the CA, for certificates that do not name the host.
- **Tables:** each needs a primary key of integer, numeric, text, varchar,
  char, uuid or date columns, none of them generated, and a replica identity
  with all of it, as the default usually is. The table picker shows the
  others, with why.
- **Two pieces of SQL**, which the console generates for the source: the
  first creates its role, which may replicate and nothing else; the second,
  run as the tables' owner, lets the role read the chosen tables and
  publishes them. Adding or removing tables later, a new password, and
  cleaning up after a deleted source each come with their own SQL.

### Plain PostgreSQL

1. In `postgresql.conf`, set `wal_level = logical` and
   `max_slot_wal_keep_size`, then restart Postgres.
2. Let Changeport's addresses reach the database's port through the
   firewall.
3. In `pg_hba.conf`, add a line per Changeport address,
   `hostssl <database> <role> <address>/32 scram-sha-256`, then reload. The
   role's name is in the first SQL.
4. Run the first SQL as a superuser. The CA is the one that signed the
   server's certificate, unless a public authority did.

### Amazon RDS and Aurora

1. In the instance's DB parameter group (the DB cluster parameter group on
   Aurora), set `rds.logical_replication = 1` and `max_slot_wal_keep_size`
   (in MB, such as 50000), then reboot.
2. Make the instance publicly accessible, and allow Changeport's addresses
   in its security group.
3. Use the RDS certificate bundle of the instance's region as the CA: RDS
   certificates come from Amazon's own CA.
4. Run the first SQL as the master user. On RDS the role gets
   `rds_replication` rather than `REPLICATION`.

### Google Cloud SQL

1. Set the database flag `cloudsql.logical_decoding` to on, then restart the
   instance.
2. Give the instance a public IP address, and add Changeport's addresses to
   its authorized networks.
3. Use the instance's server CA certificate as the CA, with `verify-ca`
   unless the instance's certificate names its DNS name: Cloud SQL's
   certificates usually name the instance, not the host.
4. Run the first SQL as the `postgres` user.

### Azure Database for PostgreSQL

1. Set the server parameter `wal_level` to `logical`, then restart the
   server.
2. Allow public access, and add a firewall rule per Changeport address.
3. Run the first SQL as the server's admin. On PostgreSQL 16 and newer the
   admin needs `REPLICATION` itself first: `ALTER ROLE <admin> WITH
   REPLICATION`.

### Supabase

1. Logical replication is on for every project.
2. Turn on the IPv4 add-on: Changeport connects over IPv4, and without it
   the direct connection is IPv6 only.
3. Connect to the direct connection, `db.<project>.supabase.co` on port 5432;
   the pooler cannot replicate.
4. If network restrictions are on, allow Changeport's addresses.
5. Use the project's SSL certificate (Database settings, SSL configuration)
   as the CA, and run the first SQL as the `postgres` user.

### Neon

1. Turn on logical replication in the project's settings (Settings, Logical
   replication). This restarts the project's computes.
2. Connect to the direct connection, the host without `-pooler`; the pooler
   cannot replicate.
3. If IP Allow is on, allow Changeport's addresses.
4. Create the role in the Neon Console (the branch, Roles & Databases, Add
   role) with the name the console shows, and enter the password Neon shows
   into the wizard: roles created with SQL cannot replicate on Neon. That
   makes the role a member of `neon_superuser`, more than Changeport needs.
5. Neon removes replication slots inactive for about 40 hours, so a source
   paused for longer loses its slot and needs a new copy of its tables
   ([runbook](runbook.md#a-lost-replication-slot)).

### Row-level security

A table with row-level security shows the source's role only the rows its
policies allow, and Postgres reports no error for the others. A copy of the
table would miss them, while their later changes stream, as logical decoding
ignores policies. So the role must see every row:

- **The policy:** the SQL that lets the role read the chosen tables adds, to
  those with row-level security, `CREATE POLICY <role> ON <table> FOR SELECT
  TO <role> USING (true)`. The table's owner may run it at any provider and
  it changes nothing for other roles. `BYPASSRLS` would show the role every
  table's rows, and only a superuser may give it, or from PostgreSQL 16 on a
  role that has it.
- **The check** (`read_access`) fails while a table's policies may hide rows
  from the role, with the statement that shows them. It passes for a role
  with `BYPASSRLS`, or with a policy of the customer's own for the role whose
  expression is `true`. A restrictive policy with any other expression fails
  it, as no other policy overrides one.
- **Every copy** is checked again just before it starts, a resync's too, so a
  table whose row-level security was turned on since waits, saying why. Its
  changes stream meanwhile.
- **A copy that ends** counts only if the role still sees every row: hidden
  during the copy, the rest of the rows would be missing. The table is then
  copied again. While the database gives no answer, the table's snapshot
  stays `Verifying`, neither done nor made again.
  Row-level security turned on and off again within one copy goes unnoticed.
- **Cleaning up** drops the policies named after the role, also those of
  tables removed from the source before: Postgres drops no role that a
  policy names.

## The console's checks

The console runs these checks before a source starts and again on request
(`internal/cdc/checks.go`). It runs them itself, from the same outbound IP
addresses as the Connect worker. Each result says what was found and, when
it failed, what to do. The checks:

- reachability, TLS and the certificate, and authentication;
- the server version, `wal_level`, the replication privilege (a superuser
  passes with a warning), and a free slot and WAL sender;
- a replication connection (`IDENTIFY_SYSTEM`), which catches a missing
  `pg_hba.conf` entry;
- the chosen tables: each exists, has a primary key Changeport can copy it by
  (see below), and is readable by the role, every row of it (see
  [Row-level security](#row-level-security));
- the chosen tables' keys, as the table picker shows them:
  - Debezium keys a table's messages by its primary key, so a unique index as
    replica identity is not enough;
  - Postgres publishes a delete, and an update that changes the key, with the
    old row's replica identity only. If that is an index without all of the
    primary key's columns, Debezium fills in the default value of the ones it
    is not given: on kind, deleting the row with ID 3 left it in Snowflake and
    marked the row with ID 0 deleted. If there is none, Postgres refuses the
    table's updates and deletes once it is published: with `NOTHING`, an index
    since dropped, or `DEFAULT` and a deferrable primary key, which Postgres
    does not use. Postgres 18 also refuses them if it has a generated column,
    as `FULL` has on a table with one. All of these fail the check, for a
    partitioned table also if only one partition has it, as Postgres goes by
    the partition's own. The reason gives the SQL that puts it right:
    `DEFAULT` if that has the whole key, else `FULL`, else an index made for
    it. The check runs before a table is copied, so a replica
    identity changed later, or a new partition with such a one, goes
    unnoticed. The tests hold each verdict to what Postgres publishes
    (`internal/cdc/identity_test.go`);
  - a primary key with a generated column fails too: the publication leaves
    generated columns out, so two rows could look the same;
  - its read-only snapshots page through a table by the key, comparing it
    with the last chunk's key, which they bind as text or a number. Postgres
    refuses that for timestamps and enums, so only keys of integers,
    numeric, text, varchar, char, uuid and date work. Tables partitioned by
    time usually have a timestamp in their key, and wait for a later
    version. These types were each tried on kind;
- the publication: inserts, updates, deletes and truncates, partitioned
  tables published as themselves, and every chosen table in it. A source
  made before truncates were published fails this check until the customer
  runs the `ALTER PUBLICATION` it shows;
- `max_slot_wal_keep_size`, which only warns.

They only connect to public addresses. The console resolves the host once,
refuses it if any of its addresses is not public, and connects only to the
addresses it resolved, while checking the certificate against the host's
name. A name cannot resolve to a public address for the check and to an
internal one for the connection.

## The console's API

The console's pages use these routes, under `/api/customer` (`api/openapi.yaml`,
`internal/console/source_handlers.go`). Members of the customer's
organization read sources; only its admins change them, and each change is
in the audit log.

| Route | What it does |
| --- | --- |
| `GET source-options` | The providers, the retention presets, the most tables, the egress addresses, and the registry's URL |
| `POST sources/setup-sql` | The SQL of a new source's two steps. The first chooses the source's ID and its role's password, which only this answer holds |
| `POST sources/checks` | Runs the checks against a database, without keeping anything |
| `POST sources/tables` | The table picker: each table with its row estimate, whether it can be synced and why not, its topic, and what stops the topic |
| `GET`, `POST sources` | Lists sources, or creates one once every check passes |
| `GET`, `PATCH sources/{source}` | A source with each table's snapshot progress and the slot's health; or changes its tables, retention or state |
| `DELETE sources/{source}?confirm={source}` | Deletes a source, with its name typed |
| `POST sources/{source}/sql` | The SQL of a change: adding or removing tables, a new password, cleaning up, or dropping the slot |
| `PUT sources/{source}/password` | Uses a new password, once it logs in |
| `POST sources/{source}/slot-dropped` | Records that the customer dropped a deleted source's slot themselves, when Changeport cannot reach the database |
| `POST`, `GET sources/{source}/catalog` | Asks the source controller for the tables of an existing source's database, for adding tables, then reads them |
| `POST sources/{source}/schema-changes/acknowledge` | Acknowledges the changes of the schema of a table, or of a custom source's topic, that an admin saw, which then no longer alert |

- **Passwords:** the console keeps no password. It returns a generated
  password once, writes a password the admin enters straight into its
  write-once Secret, and logs neither.
- **Egress addresses:** customers allowlist the addresses Changeport
  connects from: the NAT gateways' public addresses, Terraform's output
  `nat_public_ips`. `hack/platform-apply.sh` writes them into the ConfigMap
  `changeport-egress`, which the console reads as `CHANGEPORT_EGRESS_IPS`
  when it starts. On kind, it is the machine's public address, through
  which kind's nodes connect, and its console may check databases on
  private addresses (`-allow-private-databases`), as its stand-in database
  is one.
- **Adding tables:** the table picker of an existing source needs the
  database's tables, and the console cannot log in to the database: it
  never sees the password again. So it asks the source controller, through
  the annotation `changeport.io/catalog-requested`, and the controller lists
  them, at most 1,000, into the source's `status.catalog`. It forgets them,
  with the request, 15 minutes later, as they would make every update of the
  status larger.
- **Access:** the console's service account may read and change
  `PostgresSource` resources, and create the password Secrets the admission
  policy allows, but no other Secret. `hack/console-access-test.sh` checks
  that on kind.

## Guardrails

- **Names:** a source reserves its prefix `<source>.`, and nobody may create
  other topics under it. The topic names for the source's tables are computed
  and checked before it starts: valid characters, at most 200 characters, no
  collisions.
- **Capacity:** a source and every table added later count against the
  cluster's replica budget, each table's topic from the moment it is chosen,
  though Connect creates it only with the table's first record.
- **Ownership:** a source's topics are marked as its own in the console, and
  cannot be deleted while the source keeps them.
- **Hidden topics:** the platform's own topics and consumer groups, those
  starting with `changeport`, are hidden from the customer.

## What the spike proved

Before anything was built on them, a spike on kind (CHA-54) ran each untried part
of this design with the Connect image, Apicurio 3.3.3 and Postgres 17:

- **Read-only incremental snapshots work.** A role with only `REPLICATION`
  and `SELECT` copied a 5,000-row table through a signal on the Kafka signal
  topic, with no table for signals and nothing written to the database.
  Inserts, updates and deletes then streamed as they happened.
- **The heartbeat must be transactional.** With a non-transactional
  logical message, Debezium 3.7 fails during a read-only incremental snapshot:
  `PostgresReadOnlyIncrementalSnapshotContext.isTransactionVisible` throws on
  the message's missing transaction ID.
  - `pg_logical_emit_message(true, ...)` works.
  - The function is executable by every role on PostgreSQL 14 and 17.
  - Without `message.prefix.exclude.list`, the messages become events in a
    `<source>.message` topic.
- **Send each snapshot signal once.** A signal sent while the connector's
  task was failing ran once the task recovered, so it copied the table a
  second time. The source controller sends a table's signal once and follows
  its progress in the notification topic.
- **Apicurio stores its schemas in Kafka over mTLS,** with the PKCS12 key and
  truststores of Strimzi's Secrets. It needs a third topic, its events
  (`apicurio.events.kafka.topic`), named under the same prefix.
- **Standard Confluent clients read the messages.**
  - `confluent-kafka` 2.16's `AvroDeserializer` decoded keys, values and
    tombstones through Apicurio's Confluent-compatible API
    (`/apis/ccompat/v7`).
  - The converter's defaults (`headers.enabled=false`, 4-byte IDs) match it.
  - Apicurio registers nested record schemas as subjects of their own, which
    the topic's schema references.
- **Kafka's `DirectoryConfigProvider` works under Strimzi 1.3.0 and Kafka
  4.3.1,** for the database password and for the signal consumer's keystore
  passwords. No allowlist change was needed.
- **Strimzi's v1 `KafkaConnect` takes the group and its three topics as spec
  fields** (`groupId`, `configStorageTopic` and the like), not as worker
  configuration.
- **NetworkPolicies are enforced on kind** (kindnet): a deny-all ingress
  policy blocked a connection that worked without it.
  - On EKS Auto Mode, enforcement has to be turned on (VPC CNI's network
    policy agent).
  - That is checked when the dev environment comes up (CHA-24, CHA-25).

## Testing

- **`internal/cdc`'s tests** run against Postgres 13, 14 and 18 in Docker.
  - They run the SQL the console generates, as a customer would, and check
    the database after each step: creating the role, choosing, adding and
    removing tables, a new password, the connector's slot and cleaning up.
  - They also cover a certificate for another name, another CA, a wrong
    password, `wal_level = replica`, and a server that is too old.
- **On kind:** a Postgres 17 in the namespace `source-postgres`
  (`deploy/base/source-postgres`) stands in for a customer's database.
  - It runs with `wal_level = logical` and `max_slot_wal_keep_size`, and takes
    clients over TLS only, with a certificate from the local CA for
    `postgres.source-postgres.svc`.
  - Its database `app` has seed tables: `customers` and `orders` with primary
    keys, `notes` without one, and `events`, partitioned by year.
  - `hack/postgres-test.sh` (`just postgres-test`, in the core suite) checks
    the seed, opens a replication connection with `verify-full`, and checks
    that a client without TLS, or verifying the certificate against the
    service's address, is refused.
- **`hack/cdc-test.sh`** (`just cdc-test`), in its own CI suite (`cdc`),
  takes a source of the demo customer through its whole life.
  - It runs the setup SQL from `internal/cdc` (`cmd/cdcsql`) against the
    stand-in database, as a customer would.
  - It creates, changes and deletes the source as the console's service
    account, and writes its password Secret as the console does, through
    the console's RBAC and admission policy.
  - Inserts, updates and deletes reach the tables' topics, deletes with a
    tombstone. Each topic has one partition and the source's retention.
  - The slot's health is reported in the source's status.
  - A stopped source lets go of its slot, and catches up once it runs again.
  - Deleting the source drops its slot and its credentials.
  - Before any change, each table's existing rows arrive at least once.
  - The test counts committed messages, read `read_committed`: a topic's
    offsets count the transactions' markers too.
  - A worker killed while 200 inserts stream (its pod force-deleted)
    repeats and skips none: each arrives exactly once.
  - An added table, a partitioned one, arrives in full, and no other table
    is copied again.
  - A removed table's changes no longer reach its topic.
  - A table with a `NaN` among its keys is copied without that row; `NaN`s
    and infinities that stream into its key and a `NOT NULL` column leave the
    source running, and the next row arrives.
  - Large values of 35 types, nullable and `NOT NULL`, that an update left
    alone stop nothing, and the update's header names them. A client that goes
    by the header has every row as Postgres has it, also of rows updated while
    they were copied. The same goes for a table that lost columns while it was
    copied, after the worker was killed: no message has a wrong value, and no
    row is copied twice.
  - A Confluent client decodes the messages through the registry gateway
    with the customer's credentials. It sees the gateway refuse deleting the
    source's schemas, changing their compatibility, a wrong password, and
    then the right one after ten failures.
- **`hack/cdc-recovery-test.sh`** (`just cdc-recovery-test`), in the same
  suite, makes the database lose a paused source's slot by lowering
  `max_slot_wal_keep_size` and filling the WAL. Resumed, the source fails,
  says why, and its alerts fire; recovered with the runbook's steps, it
  streams from a new slot with its table copied again, and its alerts are
  quiet.
- **`hack/hanging-transaction-test.sh`** (`just hanging-transaction-test`),
  in the same suite, leaves a hanging transaction on partition 0 of Kafka
  Connect's offsets topic with `cmd/hangtxn`: a transactional record
  written with a produce request of transaction version 1 while the
  brokers' `transaction.partition.verification.enable` is off for a moment,
  so that its coordinator never hears of it. The worker restarts and cannot
  start, so a row added meanwhile stays out of Kafka at first;
  the transactions controller then aborts the transaction, the row arrives
  within 4 minutes of the hang, and the timeline says so. The kind crash
  rounds that found the failure took about 30 rounds to hit it once.
- **`hack/cdc-alerts-test.sh`** (`just cdc-alerts-test`), in a suite of its
  own (`alerts`), as it waits about 15 minutes for the alerts,
  sets the customer's source thresholds as the console does and sees them
  reach the metrics store within two minutes, one turned off having none. Then it
  takes away the source role's `REPLICATION`: the connector retries without
  end and never fails, and its phase stays Streaming. As the database is
  written to, the stall alerts fire, and the slot's share of a 64 MB
  `max_slot_wal_keep_size` passes the customer's 10%, until the customer
  turns that alert off. With `REPLICATION` back, the source reads again,
  and its alerts are quiet.
- **`hack/cdc-schema-test.sh`** (`just cdc-schema-test`), in the `alerts`
  suite too, as it takes about 15 minutes, changes a source's table one
  `ALTER TABLE` and row at a time: a column added, `integer` to `bigint`,
  then a decimal's scale and a `DROP NOT NULL` between two looks, then the
  primary key. The baseline records nothing; each later version is on the
  timeline within two minutes, in order; the status keeps the breaking,
  dangerous and cautious ones; the breaking one fires
  `PostgresSourceSchemaChangeBreaking`, which the customer turns off and on
  again; acknowledged as the console does, the changes stay in the status
  and no longer alert; and a provisioner restart repeats no event and
  changes no status. Java consumers with classes generated from the table's
  schemas before and after the scale change, read through Confluent's
  deserializer, each misread the other's decimals, as the customer docs say.
- The four tests evaluate the alerting rules against VictoriaMetrics for
  their source (`internal/alerts`), whose unit tests also check every
  rule's runbook section and metrics.
- **`hack/debezium-upgrade-test.sh`** (`just debezium-upgrade-test`), in a
  suite of its own (`debezium`), which CI runs for changes to the Connect
  image or the check, builds the image at a base commit (`origin/main`, or
  the commit before in CI) on the working tree's Strimzi Kafka image,
  streams a source of the demo customer on it, and rolls the Connect workers
  onto the working tree's image. Its table has a column of each common
  Postgres type and a key of three. The schemas each image wrote a row with,
  read by the ids in the row's own bytes, must stay compatible both ways and
  mean the same: the envelope, Debezium's `Source` and `event.block`
  records, the row's columns as the source controller rates them, and the
  key, which must not change at all (`schemachange.CompareUpgrade`). What
  changed is printed in plain words for customers.
- **The console's tests** (`internal/console`) cover each route of the API
  and the guardrails, and run the console's Kubernetes calls against a real
  API server (envtest) as its service account, with its ClusterRole and its
  admission policy.
- **The console's pages** (`web/e2e/clerk/sources.spec.ts`, in the Clerk
  suite) run the wizard against the same database as an admin, running the
  SQL it shows, then pause and resume the source, add and remove a table,
  give it a new password, change its retention, show it to a member, and
  delete it.

## Steps

Each step is an issue in the milestone and a pull request with its tests:

1. [CHA-54](https://linear.app/personal-rp501/issue/CHA-54): the Kafka Connect image, and a spike of the parts no one has run yet
2. [CHA-55](https://linear.app/personal-rp501/issue/CHA-55): Postgres with logical replication on kind
3. [CHA-56](https://linear.app/personal-rp501/issue/CHA-56): naming, setup SQL and checks (`internal/cdc`)
4. [CHA-57](https://linear.app/personal-rp501/issue/CHA-57): the `PostgresSource` resource
5. [CHA-58](https://linear.app/personal-rp501/issue/CHA-58): the CDC runtime from the template
6. [CHA-59](https://linear.app/personal-rp501/issue/CHA-59): streaming changes into topics
7. [CHA-60](https://linear.app/personal-rp501/issue/CHA-60): snapshots, and adding and removing tables
8. [CHA-61](https://linear.app/personal-rp501/issue/CHA-61): the registry gateway
9. [CHA-62](https://linear.app/personal-rp501/issue/CHA-62): the console's API
10. [CHA-63](https://linear.app/personal-rp501/issue/CHA-63): the console's pages
11. [CHA-64](https://linear.app/personal-rp501/issue/CHA-64): monitoring and the runbook
