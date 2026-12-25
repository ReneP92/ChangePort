# Custom sources

A custom source is a customer's own program that writes into Kafka, made
known to Changeport. The customer adds one in the console next to their
Postgres sources, names it, and picks or creates the topics it writes. The
console hands back the source's own credentials, the schema registry's
address and code samples; the customer runs the program wherever they like.
Its topics can land in Snowflake like a Postgres table's, merged by key,
because every message carries a schema the registry holds to the rules.

This document is the design. Its decisions are in
[PROJECT_PLAN.md](PROJECT_PLAN.md) ("Custom sources"), and the work in the
[Custom sources milestone](https://linear.app/personal-rp501/project/changeport-a238aca671f4).

## Why

Customers' data does not all live in Postgres: an orders API, a job that
reads a vendor's feed, a script that replays a CSV. Today they can produce to
Kafka with the one `admin` user, but Changeport knows nothing about those
producers. It can't say which one wrote a topic or when it last did, can't
revoke one without revoking all, and can't land their topics in Snowflake,
whose sink reads only Debezium's messages.

A custom source makes such a producer a first-class source:

- **Its own credentials,** limited to its topics, so one leaked password or
  one retired program is revoked alone, and every write names its source.
- **One place to start,** with the connection details and a producer example
  in the customer's language, filled in for this source.
- **Seen in the console:** whether it is writing, how much, and its errors.
- **Landing in Snowflake,** like a Postgres table, from the same
  destinations.

Running the program for the customer (managed Connect with their own
connector) is Phase 7 and stays out of scope; this design leaves room for it,
as a later way to run the same kind of source.

## Goals, non-goals and anti-goals

**Goals**

- A customer adds, changes and deletes custom sources in the console,
  admins only, like Postgres sources.
- Each source has its own Kafka user, allowed to write only its topics, and
  its own registry rights, allowed to register schemas only for its topics.
- Several sources may write one topic, and one source several topics.
- Every message of a source's topics is Avro with a registered key and value
  schema. The registry refuses a value schema that breaks readers, and any
  change of the key.
- The source's page shows its connection details, a `client.properties`,
  tested producer examples, and whether and how much it writes.
- A destination lands a custom source's topics in Snowflake, exactly once,
  from topics of any number of partitions.
- Schema changes the registry lets through but which still hurt consumers
  (a decimal's scale, a rename) warn as they do for Postgres (CHA-103).

**Non-goals (for now)**

- Running the customer's code (Phase 7).
- Schemaless topics (plain JSON or bytes) for custom sources: such a topic
  can't land in Snowflake, and any program can already write one as `admin`.
- Protobuf or JSON Schema: Avro only, as for Postgres.
- Compacted topics. A custom source's topics keep the customer's retention
  presets, so a resync rebuilds a table from what its topic still holds (see
  [Resyncing](#resyncing)). Compaction is the natural follow-up.
- Consumers registered the same way (an app's own user for reading).
- Reading or writing with a source's user outside its topics, such as
  read-process-write apps that consume too.
- Replacing `admin`. It keeps every right it has but one: like a Postgres
  source's topics, a custom source's topics are written only by their
  sources (see [The Kafka user](#the-kafka-user)).

**Anti-goals: what would make this a failure even if it works**

- A producer that can write a topic it was not given, or register or loosen
  another topic's schemas.
- A schema change that silently corrupts a warehouse table: rows merged
  under the wrong key, values misread by type or scale.
- A customer who can't tell whether their program is writing.
- Code samples that don't run as shown.
- A second sink, decoder or registry path that drifts from the Postgres one;
  custom sources reuse the same parts, made general.

## Today

The design builds on these, mapped from the code:

- **One Kafka user per customer,** `admin`, with every right on every topic
  except denies on `changeport.*`, Kafka's `__` topics and each Postgres
  source's `<source>.` prefix
  (`internal/provisioning/templates/customer-cluster.yaml.tmpl:410-495`).
  Nothing creates Kafka users dynamically, and the console has no rights
  on KafkaUsers (`deploy/base/console/console.yaml:18-49`); it reads a fixed
  list of Secrets by name (`internal/provisioning/spec.go:289-295`).
- **Postgres sources** are custom resources the console creates
  (`internal/console/sources.go:103-114`). The customer controller lists them
  into the provisioning `Spec`, and the one template renders everything per
  source from it: the connector, the deny rule, the sink's and Connect's
  rights, the gateway's protected names.
- **The schema registry** (Apicurio 3.3.3) and its gateway render only with
  a Postgres source (`Spec.CDC()`, `spec.go:362`). The gateway takes one user
  and password, `admin`'s (`internal/registrygateway/gateway.go:37-53`), and
  refuses changes to Postgres sources' subjects and the global settings
  (`:132-169`). Compatibility stays `NONE` for Postgres sources, as a rule
  would stop Debezium ([cdc.md](cdc.md#schema-changes)).
- **The gateway did not clean paths:** it decided on a path's first
  segments but passed the raw path on, so `/x/../config` skipped its
  rules. Reproduced on kind, it was not reachable: Apicurio 3.3.3 answers
  404 to any path with a dot or empty segment. The gateway now refuses such
  paths itself and forwards the path its rules checked (CHA-104).
- **The sink** reads every partition of each topic (CHA-112, see
  Partitions in [Landing in Snowflake](#landing-in-snowflake)) and orders a
  key's changes by offset (`internal/sink/warehouse.go`). It decodes
  Debezium's envelope for a Postgres source's tables
  (`internal/sink/change.go`), and a custom source's keyed Avro messages for
  its topics (`internal/sink/record.go`, CHA-113). A destination names a
  source of either kind (`api/v1alpha1/snowflakedestination_types.go`). A
  Postgres table's resync has the source copy the table again
  (`internal/controller/resyncs.go`); a topic's reads the topic again.
- **Types:** plain Avro `date`, `time-*` and `timestamp-*` map to
  `NUMBER(38,0)` and then fail to load, as the decoder yields times
  (`internal/snowflake/types.go:294-320`); a plain decimal's precision is
  ignored; enums, maps, fixed and nested records don't map.
- **Client telemetry** (KIP-714) is labelled by `principal` and `client_id`
  (`internal/agent/telemetry.go:84-90`), so a per-source user makes metrics
  attributable. Only Java 3.7+ clients report their writes per topic:
  librdkafka's push only KIP-714's required metrics (connections, latency,
  throttling, queue time), without a topic, and franz-go pushes none, as
  seen on kind (CHA-110).
- **The console's code examples** come from `site/content/docs/connecting.md`
  (Java, Python, Go, Node.js, command line), all with string serializers, and
  run on kind by `hack/connecting-guide-test.sh`.

## Approaches considered

Where the program runs:

1. **The customer runs it; Changeport registers it** (chosen). A source is
   a user, its rights, its schemas and its activity. Nothing of the
   customer's runs on our nodes; the work is in rights, the registry and the
   sink.
2. **Changeport runs it** as a connector plugin in the customer's Connect
   worker. That is Phase 7 with arbitrary code: sandboxing, egress rules,
   plugin vetting. Left for later; a custom source's resource can grow a way
   to run it.

How the schema is known, for Snowflake:

1. **Defined in the producer's code, registered in the registry, held to
   rules there** (chosen). Standard Avro serializers register on first write.
   The registry refuses breaking changes to everyone, so nothing bad reaches
   a consumer or the warehouse, and the error lands in the code that can fix
   it.
2. **Inferred from JSON messages.** Types are guessed (an integer or a
   price, text or a date), the key can't be guessed, and one stray message
   reshapes the warehouse table.
3. **Defined in a console form,** with producers held to it. Two copies of
   the schema to keep in step, and a form that can't express what Avro can.

Breaking changes: **refused** by the registry for custom sources (chosen),
where Postgres sources warn, because there the refusal would stop Debezium,
and here it stops only the program that sent it, which its owner can fix.

A message that breaks the rules anyway: **stop the table at it, and let an
admin skip it** (chosen), so that nothing goes missing without someone
deciding; skipping such messages by itself and counting them would keep the
warehouse going but lose rows unseen. To make such messages rare, only a
topic's sources may write it.

Topics that already hold data: **accepted, landing from when they joined**
(chosen), as moving an existing producer over is the common start; taking
only new, empty topics would be simpler but make every such move a new
topic too.

## Design

### The resource

A new custom resource, `CustomSource` (`api/v1alpha1`), in the customer's
namespace, created by the console:

- **Name:** the same rules as a Postgres source's (at most 40 characters,
  lowercase, not starting `changeport`, `strimzi` or `connect-`), unique
  across both kinds: the console refuses a name either kind has.
- **`spec.id`:** six characters, as for Postgres sources, so that a name can
  be reused after a delete without inheriting anything.
- **`spec.topics`:** 1 to 50 topic names. A topic may be in several sources.
  It may not be reserved (starting `_`, `changeport`, `strimzi` or
  `connect-`, in any case), which the resource refuses; a topic under a
  Postgres source's `<source>.` prefix doesn't join (below).
- **`status`:** `phase` (Pending, Ready, Deleting), a `Ready` condition with a
  reason (`Ready`, `Starting` while Changeport's own users for the customer's
  sources are made, `WaitingForUser`, `RotatingPassword`,
  `WaitingForRegistry`, `TopicRefused`, `Unreachable`, `Deleting`), `user`
  (the Kafka user's name), `passwordRotation` and `passwordRotatedAt`, and the
  topics that joined, each with `joinedAt`. What became of each topic's
  schemas is in a `TopicSchemas` of its own ([Schema-change
  warnings](#schema-change-warnings)).
- **Finalizer** `changeport.io/custom-source`, held until the source's
  KafkaUser is gone, and with it its rights. Its registry rights go with
  the gateway's user list (CHA-107).

**The custom source controller** (`internal/controller/customsource.go`, in
the provisioner) lets each topic of `spec.topics` join once it checks it,
as [Topics that already hold data](#the-console) says: the topic exists,
isn't compacted, isn't under a Postgres source's prefix, and its subjects
meet the rules. It then records `joinedAt`, sets the value subject's
compatibility (see [The registry](#the-registry)), and doesn't check the
topic again; a topic taken off the spec leaves the status. The source is
Ready once its user's Secret exists, every topic joined and the registry
gateways accept it ([The gateway](#the-gateway)); otherwise the
`Ready` condition names each refused topic and why, and the controller
looks again every 10 seconds. It reads topics as its own user,
`changeport-sources`, on the internal mTLS listener, with Describe and
DescribeConfigs on topics and Describe on the cluster only.

The customer controller lists custom sources into the `Spec` as it lists
Postgres sources (including ones being deleted, so the template keeps
rendering their denies until they are gone), and the template renders all
the rest. Nothing per source is hand-written.

### The Kafka user

The template renders a `KafkaUser` per custom source, named
`source-<name>` (`admin` is a valid source name, so the prefix keeps the
names apart), SCRAM-SHA-512 on the external listener:

| Resource | Pattern | Operations |
| --- | --- | --- |
| each topic of `spec.topics` | literal | Write, Describe, DescribeConfigs |
| transactional ID `<name>.` | prefix | Write, Describe |
| cluster | | IdempotentWrite, Describe |

- No group or read rights: a source writes.
- **Not a Postgres source's topics:** a topic under a Postgres source's
  `<source>.` prefix gets no right, even when listed: the console refuses it,
  and the controller refuses it to join, but a Postgres source made meanwhile
  may still take the prefix.
- **Only sources write a source's topics:** the template denies `admin`
  Write on each topic in any custom source, as it denies the `<source>.`
  prefix of a Postgres source. Several sources may still write one topic.
  Reading and the topic's settings stay `admin`'s.
- Transactions are allowed under the source's own prefix, so exactly-once
  producers work; the customer docs say to start `transactional.id` with the
  source's name and a dot.
- Strimzi writes the password to Secret `source-<name>`. The console reads
  it by name: `ConsoleSecrets()` gains each custom source's Secret, so the
  template's Role lists them.
- **Activity metrics:** each user gets a Strimzi quota
  (`producerByteRate`) far above what its cluster profile can take, so it
  never throttles; with a quota set, the brokers report each user's produce
  byte rate, which tells whether a source writes even when its client sends
  no telemetry. The spike (CHA-105) found the series:
  `kafka_server_produce_byte_rate{user="<user>", client_id=""}`, in bytes
  per second over the quota's window, 0 once the user stops writing, and
  `kafka_server_produce_throttle_time`. Once any user has a quota, every
  user that writes has the series, `admin` and the registry's included
  (found on kind in CHA-106, correcting the spike), and a deleted user's stays
  until Kafka drops its idle sensors; the allow list admits only the byte
  rate, so the bound is one series per source and broker, plus a few for
  the platform's users and `admin`. The
  brokers' metrics allowList gains `kafka_server_produce_byte_rate`; changing
  the allowList rolls no broker. Record the bound in
  [metrics-labels.md](metrics-labels.md).

**Rotating the password:** an admin asks in the console; it sets an
annotation, `changeport.io/rotate-password`, with the time (RFC 3339). The
custom source controller deletes the user's Secret when it was made before
the request (by UID, so it never deletes a newer one it hasn't seen yet);
the User Operator writes a new password, and the controller records
`passwordRotatedAt`, the new Secret's creation. A request in the future
waits for its time. New connections with the old password fail at once,
which the console says before the admin confirms. Overlapping passwords are
not offered.

**Within a minute:** the brokers make SASL connections log in again every
minute (`connections.max.reauth.ms` 60000), so a program that keeps a
connection open stops within a minute of its password rotating or its
source going, rather than whenever it reconnects. Rolling this setting out
rolls every customer's brokers once.

### The registry

- **Rendered with any source:** the registry and gateway render when the
  customer has a source of either kind (`Spec.Registry()`); Connect only with
  a Postgres source (`Spec.CDC()` as today).
- **Subjects:** topic name strategy only, the serializers' default:
  `<topic>-key` and `<topic>-value`, with the records inline. A schema under
  any other subject for a custom source's topic is refused by the gateway.
- **Rules, set by the platform:** when a topic joins a custom source, the
  custom source controller sets, through the in-cluster registry, the value
  subject's compatibility to `FULL_TRANSITIVE` before the first version can
  be registered. That lets the common change through (adding a field with a
  default) and refuses what breaks old or new readers. Apicurio's
  Confluent-compatible API takes a subject's config before its first
  version (`PUT /config/<subject>`; the spike, CHA-105), and refuses an
  incompatible registration with 409, error code 409, for every caller,
  `admin` through the gateway included.
- **The key never changes:** a key's fields are the warehouse table's merge
  key, and a changed key would merge rows wrongly. The gateway refuses a new
  version of `<topic>-key` once it has one: before passing a registration it
  looks the schema up under the subject (`POST /subjects/<subject>`):
  - 200, a schema the subject has, passes, adding no version. A topic that
    joined with a key of two versions keeps both, as its producer registers
    its current one as it starts.
  - 404 with error code 40401, a missing subject, passes (the first
    version), and so does 40403 for a subject whose versions were all
    deleted.
  - 404 with 40403, any other schema, is refused with 409 and "The key of
    topic orders, of custom source shop, can't change: its fields are what
    destinations merge rows by. Write to a new topic.", naming the source
    that registers when two write the topic. A schema that is no Avro is
    refused the same way once the subject has a key: the lookup doesn't
    parse it.
  - The registry's refusal of a first version, such as of a schema that is
    no Avro, reaches the client as it is; a lookup the registry doesn't
    answer gets 502, rather than letting the registration through.
- **The key rule holds against races and tricks:** two first versions may
  register at once, through either replica, both looking up an empty
  subject. So after registering a first version, the gateway looks its
  schema up again; if it isn't the subject's first live version, it takes
  back the version it added, softly, then for good, and answers 409. It
  does so even if the client went away meanwhile; only the pod stopping
  between the two could leave the second key. Another loser with the same
  schema may take it back first, which is as good. The lookup and the
  registration carry only `normalize` of the client's query, as
  `deleted=true` makes the lookup find a deleted old key, which registering
  would bring back as the latest. On kind, two sources registering
  different first keys of a shared topic at once got one 200 and one 409,
  and the subject one version.
- **Rules hold for everyone:** a topic's compatibility is the platform's to
  set, so the gateway refuses `admin` changing the config of a custom
  source's subjects too; `admin`'s registrations go through the same rules.
- **Comparing keys:** serializers in different languages write the same
  record with different whitespace or attribute order. The registry's
  lookup finds such a schema, and one with docs added, as the same (the
  spike, CHA-105); registering it again adds no version. An added property,
  such as `connect.name`, makes it another schema. On kind, the same key
  from Python's serializer, written by hand over several lines, and from
  Java's, as Avro prints it, registers once (`hack/custom-source-test.sh`).
- **When a topic leaves every custom source,** its subjects keep their
  versions and rules; the console says so. Deleting a topic doesn't delete
  its subjects, as today.

### The gateway

- **Clean paths** (CHA-104, done first, standing alone): the gateway refuses
  dot and empty segments, escaped or not, serves only the Confluent API's
  parts clients use (`subjects`, `schemas`, `config`, `mode`,
  `compatibility`, the list of `contexts`), and forwards the path its rules
  checked, each segment escaped anew. Rights per user build on that.
- **Several users:** the gateway takes a list of users, each with its
  password file and its rights. `admin` keeps today's; each custom source's
  user may read everything the customer may, and change only its topics'
  `-key` and `-value` subjects, within the rules above. The template renders
  the list from the `Spec`, one `-custom-source=<name>:<user>:<password
  file>:<topic>,<topic>` argument per source not being deleted, and mounts
  each user's Secret as optional, so a source whose Secret isn't written
  yet has no user rather than blocking the pod. Its topics are the source's
  even then: the rules above hold for them from the moment the source is
  added. Two sources may write a topic, and each registers its schemas.
- **New users roll the gateway:** a new source changes its pod spec. The
  spike (CHA-105) found that a roll drops connections today: of 438
  registrations sent every 0.2 seconds while the one replica rolled, 2 got
  no answer, as the gateway stops accepting connections the moment it is
  asked to stop, while the load balancer still sends it new ones. So it
  runs two replicas with a disruption budget, and a stopping one keeps
  serving. Postgres sources roll it today too, as its sources argument
  changes.

  That alone still lost 1 of 124 registrations in CI, and repeating
  `hack/custom-source-test.sh`'s rolls on kind under load showed three ways
  to lose one: a stopping replica that failed its readiness at once had its
  node drop connections, one that never failed it was sent connections once
  it had closed, and replicas replaced faster than the load balancer checks
  their nodes left it none. [cdc.md](cdc.md) has the times that close all
  three. With them, none of 455,243 registrations failed over 126 rolls on
  kind, most of them close together, with every CPU busy.
- **A source is ready once every gateway accepts it** (CHA-140). Until then a
  gateway that doesn't know what is new refuses it, and after 10 refused
  sign-ins locks the program's address out for 5 minutes. On kind, before
  this, a program that started as its source became ready was refused on and
  off for up to 15 seconds after the source was new (401, then 429), 24
  seconds after a topic was added (403), and 5 minutes after a new password
  (401, then 429). The Deployment can't say when this is over: it counts no
  stopping pod, and a pod reads passwords from mounted Secrets, which the
  kubelet updates some time after they change. So the controller asks each
  pod, on its health port, which only the provisioner may reach:
  `/custom-sources` lists the sources it knows, each with its topics and a
  digest of its password. The source waits, as `WaitingForRegistry`, until all
  that may take connections know its user, password and topics. A pod that
  doesn't answer counts too, unless it isn't ready a minute after it was made,
  or should have stopped by now. Once ready, a source isn't asked about again
  until its topics change or an admin asks for a new password, so another
  source's roll doesn't hold it up.
- **Its messages** name the source and the topic, in the console's plain
  words, as today's do.

### The console

**Sources list** (`web/src/pages/sources/Sources.tsx`): titled "Sources",
one table for both kinds, with a Kind column. Postgres rows keep their
database, tables and retained WAL; custom rows show their topics and
activity.

```
Sources                                              [Add source]
Source          Kind      Status            Writes to
orders-db       Postgres  Streaming         12 tables
orders-api      Custom    Writing · 2.1 MB/s orders, refunds
backfill-job    Custom    Idle · 3 days      orders
```

**Adding a source:** "Add source" opens a choice of kind at `/sources/new`;
Postgres continues to today's wizard at `/sources/new/postgres`, custom to a
short form at `/sources/new/custom`:

1. **Name** (with the shared rules and the hint that its user will be
   `source-<name>`).
2. **Topics:** pick existing topics, or create one inline with the topic
   form the console already has (`CreateTopicForm`).
3. **Create:** the console creates the resource, then shows its page.

**Topics that already hold data** may join a source, the usual way to move a
program that writes as `admin` today. What a topic held before it joined was
never held to the rules, so:

- **Refused:** a compacted topic, or one whose subjects already hold
  versions that don't meet the rules (value versions not
  `FULL_TRANSITIVE` with each other, more than one key version, or a
  subject other than `<topic>-key` and `<topic>-value` for it). The console
  says which and why, and suggests a new topic. The controller checks again
  before it sets the rules.
- **Accepted:** the controller records, per partition, the topic's end
  offset when it joined (`status.topics[].joinedAt`). Landing in Snowflake
  starts there (see [Landing in Snowflake](#landing-in-snowflake)); the
  console says that what came before won't land.
- **A Postgres source added later** whose `<name>.` prefix covers a custom
  source's topic is refused, as is a custom topic under a Postgres prefix.

**A custom source's page:**

- **Status:** Starting (its user isn't ready), Waiting for its first write,
  Writing (with its rate), or Idle since a time; plus errors its clients
  report.
- **Connect:** bootstrap address, username `source-<name>`, the registry's
  address, "Download client.properties" for admins (audited), and "Rotate
  password".
- **Code samples:** an Avro producer per language (Java, Python, Go,
  Node.js), reading the environment variables the Connect page's programs
  that write use, plus the registry's, for the first of the source's topics or another the viewer
  picks. An example registers its order's key for the topic, for good, so the
  page and the doc say to try them on a topic made for it. The samples come from a
  new customer doc, `site/content/docs/custom-sources.md`, extracted like
  the connecting examples and run on kind, unchanged, by
  `hack/custom-source-examples-test.sh`, which also has every language write
  the same keys to a topic of three partitions, each to one partition only. They show a key record and a value
  record, and a delete as a null value.
- **Topics:** each topic with its schema version, rate, records per second,
  errors and the clients writing it (from telemetry, when they report it).
- **Schema changes:** the notices from CHA-103, under their topic, on the
  page of each source that writes it; acknowledging one does so for all.
- **Manage:** change topics, delete (typed name). Deleting removes the user
  at once, so its programs stop being able to write; the topics and their
  schemas stay.

**Elsewhere:**

- **Connect** is for apps that read, and sends those that write here first.
  What a custom source doesn't take, other formats than Avro and compacted
  topics, keeps its examples there, with the `admin` user
  ([console.md](console.md)).
- **Topics:** a topic shows every source that writes it (the API's single
  `Topic.source` becomes a list of sources with their kinds). A topic a
  custom source writes can't be deleted until no source has it ("Remove it
  from its sources first"), as for Postgres; its settings stay the
  customer's, except that adding partitions is refused while a destination
  lands it (see Partitions in [Landing in Snowflake](#landing-in-snowflake)).
- **Topology:** a producer whose principal is a source's user is labelled
  with the source.
- **Members** see everything but the credentials and the buttons, as on
  Postgres sources.
- **Audit:** "source created", "source changed", "source deleted",
  "source password rotated", "credentials downloaded", with the source's
  kind.

**API** (`api/openapi.yaml`): a `kind` on sources, with `postgres` and
`custom` shapes; `POST /api/customer/sources` takes either; per custom
source `GET .../client-properties` and `POST .../rotate-password`. The
`Sources` interface (`internal/console/sources.go:25-50`) gains the custom
kind, and the console's ClusterRole gets `customsources`.

**Activity:** (CHA-110) status comes from the brokers' per-user produce
rate (every client), detail from client telemetry filtered by the source's
user (clients that report). The metrics `Filter` gains a `User`, which
selects `principal="User:<user>"` of client series and `user="<user>"` of
the brokers' (`metrics.UserBytesIn`, `metrics.UserLastWrite`). Each source
in `GET /api/customer/sources` and on its own carries `activity`:

- **The rate's window:** Kafka's rate of a user spans its quota window,
  11 one-second samples by default, shorter than the 30-second scrapes:
  on kind, 4 of 6 single messages written 40 to 60 seconds apart never
  showed, and such a source stayed waiting. The brokers'
  `quota.window.num` is 41 (`provisioning.QuotaWindow`), so every write
  shows in a scrape. It applies to every quota, and custom sources' are
  the only ones, which never throttle. Changing it rolls the brokers once.
- **Writing** while the user's rate, averaged over 2 minutes, is above 0:
  a few scrapes, so a source that writes in bursts does not flicker, and
  a new one shows within a minute.
- **Idle** since its last write: when the rate last changed
  (`tlast_change_over_time`), of series ever above 0, over the store's
  30 days, which is when it fell to 0, less the rate's window. A user's
  series is 0 from its first connection, so the last change alone would
  date a source that never wrote. A write before the source was created is an earlier
  source's of the name. A source older than 30 days with no write in them
  is idle since a time the store no longer knows. Known gap: a source
  recreated within about a minute of its namesake's last write, by a
  program still connected as the user (Kafka checks credentials again only
  at reauthentication, 60 seconds), shows that write as its own.
- **Waiting** for its first write otherwise.
- Left out while the metrics store doesn't answer: the page shows Ready.

`GET /api/customer/sources/{source}/activity` gives each of its topics'
bytes, records and errors a second over 5 minutes, and the clients writing
it by client ID with their instances, from telemetry; and the records a
second its programs failed to send, including those they refused before
sending. Members read both. A client shows once the store has its rate,
from its second push, rather than writing nothing before. While the store
doesn't answer, it is 503 with a message the page shows. Instant queries
pass `latency_offset=1ms`: VictoriaMetrics otherwise answers for 30 seconds
earlier, which would delay a new write's status by as much.

### Landing in Snowflake

Built in CHA-113, and tested on kind by
`hack/snowflake-custom-sink-test.sh` and in the console by
`web/e2e/clerk/destinations.spec.ts`.

**Choosing:** a destination names a source of either kind. For a custom
source it picks topics instead of tables: `spec.customSource` and
`spec.topics`, exactly one of `spec.source` (Postgres) and
`spec.customSource` set, enforced by the CRD. The console's destination
flow works from a custom source's page ("Add a Snowflake destination") as
from the Destinations page, which lists sources of both kinds; source names
are unique across kinds. Each topic lands in a table named after the topic
(dots and dashes as underscores), with the existing collision checks. A
topic that has not joined its source can't be added; one already delivered
stays, its table waiting.

**Reading:** the sink gets a second decoder, chosen per destination, that
produces the same `Change` values the folding and merging already take:

- **Message shape:** the key is an Avro record; the value is an Avro
  record, the row as it is now. A value merges as an upsert. A null value
  (a tombstone) deletes the row, kept and marked as today, with the key's
  fields decoded from the key.
- **The table's columns** come from the value schema; the key's fields must
  each be a value field of the same name, or the table stops saying so. A
  tombstone uses the latest value schema the topic has.
- **A message is the whole row** as the topic's latest value schema reads
  it: a field its writer's schema lacks (an older program still running)
  takes its default, as any Avro consumer on the latest schema reads it.
  (Decided in review.)
- **Only the topic's schemas:** the decoder accepts a message only if its
  key's and value's schema IDs are versions of `<topic>-key` and
  `<topic>-value`. Clients write a global ID, so a message could otherwise
  carry another topic's schema and skip this topic's rules.
- **When it changed:** the record's Kafka timestamp, in place of the commit
  time Postgres gives; the status, metrics and docs say "written" for these
  tables. The metrics' `table` label is the topic's name.
- **A tombstone before any value schema** changes nothing: the topic has no
  columns to read its row by yet.
- **Types:** plain Avro logical types join the mapping, for both decoders:
  `date`, `time-millis`/`-micros`, `timestamp-millis`/`-micros`,
  `local-timestamp-*`, `decimal` on bytes and fixed with Avro's own
  precision, `uuid`, enums as text, fixed as binary, maps and nested records
  as `VARIANT`. A union of several types still stops the table, with its
  name. [snowflake.md](snowflake.md) gains an Avro-type table beside the
  Postgres one.
- **Rights:** the sink's user reads each landed topic while its source
  writes it, rendered from the destinations. The sink renders with the
  registry and destinations, without Connect (`Spec.Sink()`,
  `internal/provisioning/spec.go`).

**Partitions:** custom topics have any number of partitions (the console
proposes 3), so the sink reads every partition of a table's topic, for
both kinds:

- A table's position is one offset per partition, all written in the merge's
  transaction; the offsets table already keys by table and partition
  (`internal/snowflake/checks.go:222-228`).
- A key's changes stay in order because a key always goes to the same
  partition while the partition count holds and every writer hashes keys
  alike. The warehouse row records its partition, and the merge compares
  offsets within it.
- **One partitioner:** Java's client and franz-go hash keys with murmur2,
  while librdkafka's clients (confluent-kafka for Python, Node.js and Go)
  default to CRC32, so two sources with different clients would send one key
  to different partitions. The code
  samples and docs set librdkafka's `partitioner` to `murmur2_random`. If the
  sink still sees a key on a partition other than its row's, it stops the
  table, naming the partitioner as the likely cause. (Decided in review.)
- **Adding partitions** would move keys and break that order. While a
  destination lands a topic, the console refuses it and the template denies
  `admin` Alter on the topic; if the count changes anyway, the sink stops
  the table, asking for a resync.
- Exactly once per partition is tested like the Postgres source's: kill the
  sink mid-merge with a three-partition topic and keyed writes on all
  partitions.

**Resyncing:** a custom source can't copy a table again, so a resync
rebuilds the table by reading its topic from the start of each partition,
or from where the topic joined its source if that is later, then replaces
the table as today. The console says first that the table will hold what the
topic still holds, its retention, and that rows written earlier and not
since are lost. A table's first load reads from the same place.

A topic's join offsets carry no topic ID (`status.topics[].joinedAt`), so a
topic deleted and made again under its name after joining starts from the
old topic's offsets. That is left as a follow-up: the sink already stops a
table whose topic's ID changed, asking for a resync.

**A message that breaks the rules:** the brokers can't check what a source
writes, so a message may not be Avro, may have no key or a key that isn't a
record, or may carry a schema that isn't its topic's. Nothing is skipped
silently:

- The table stops at the message: the changes before it land first, as
  today, and its status names the partition and offset and what is wrong.
- An admin may skip it from the console ("Skip this message"). The skip is
  recorded on the destination (`spec.skips`: the topic, its ID, the
  partition and the offset, at most 1,000), audited, and honoured by every
  later read, a resync's included, so the same message never stops the
  table again. The console skips only the message the table stops at now,
  or its resync's copy waits at (a copy waits rather than fails, as its
  next attempt would stop there again), and drops the skips of topics
  neither the destination delivers nor its source writes: a topic that
  left its source and was written meanwhile lands only what was written
  after it joined again, past them. A
  topic made again under its name has a new ID, so the old skips don't
  apply to it.
- The topic's latest schemas that make no table, such as a value version
  that dropped a key field, are no message's fault: the table stops with
  nothing to skip, and goes on once a later value version can land.
- The source's page shows the stopped table too, since the source's own
  program most likely wrote it.

**Schema changes:** a new value version merges as today (added columns,
widened numbers, dropped columns kept). What the registry lets through but
the sink can't follow stops the table, asking for a resync, as today.

### Schema-change warnings

The registry's rules let some changes through that still hurt consumers: a
decimal's scale, a rename (one field dropped and one of the same type added
in one version, each with a default), a timestamp's precision. They warn as
a Postgres table's do ([cdc.md](cdc.md#schema-changes), CHA-103), with these
differences (CHA-114):

- **The history is the topic's, not a source's.** A `TopicSchemas` in the
  customer's namespace, one per topic that custom sources write, keeps the
  versions last classified and the changes that can hurt, in its status. So
  a topic that several sources write warns once, shows on each source's
  page, and is acknowledged once for all of them. Its name is a hash of the
  topic's, as topics' names may hold what Kubernetes names may not.
- **Life:** the custom source controller makes it as the topic joins its
  first source, and again should it go while a source writes the topic. Its
  own controller (`internal/controller/topicschemas.go`) deletes it once no
  source, but those being deleted, names the topic. The versions there at
  its first look are its baseline.
- **Detection:** its controller reads the topic's `-value` and `-key`
  versions once a minute, with the code the Postgres source controller uses
  (`internal/controller/schemachanges.go`), and compares the registered
  records themselves, where Debezium's envelope refers to a row record. A
  value or key that is no record is skipped.
- **Classifier:** the same (`internal/cdc/schemachange`), which also looks
  into records inside the value, in arrays, maps and unions too, naming
  their fields after the record (`Address.zip`), and knows what Debezium
  never writes: fields renamed by an alias, defaults on both sides of a
  rename, enums' values and defaults, and decimals in a `fixed`.
- **Acknowledging:** the same endpoint, naming the topic instead of a table;
  the console leaves the acknowledgements in the same annotation, on the
  `TopicSchemas`.
- **Metric and alert:** the same metric, with `kind="custom"` and the topic
  ([metrics-labels.md](metrics-labels.md)). `CustomSourceSchemaChangeBreaking`
  fires per topic, and the customer's one switch, `sourceSchemaChange`, turns
  it and the Postgres sources' alert off.

`hack/custom-schema-test.sh` (`just custom-schema-test`), in the `alerts`
suite, proves it on kind: two sources write a topic whose decimal changes
scale and whose field is renamed, through the registry gateway; each warns
once and alerts until acknowledged once, a provisioner restart repeats
nothing, and the history goes with the last source.

### Deleting

Deleting a custom source removes its user (its programs can no longer
write), its gateway rights, its activity quota and `admin`'s write deny on
its topics, unless another source still writes them. Its topics, their
subjects and rules, and the warehouse tables stay.

A destination's table whose topic leaves its source, by a change of topics
or by a delete, stops, refused, with its rows kept, as a Postgres table the
source no longer syncs does ([snowflake.md](snowflake.md)). Once the topic
joins again, at new offsets, the table goes on, unless something wrote to
it while it was out: that is not the source's, and `admin` may have written
it or added partitions meanwhile, so the sink stops the table, whose
position is behind where the topic joined, and asks for a resync, which
lands what was written since. Two destinations,
of two sources that share a topic, may each land it, in different schemas;
the existing checks refuse a second table of one name in one schema.
(Decided in review.)

## Constraints

- One template renders every customer's resources; custom sources are
  rendered from the `Spec`, never hand-written.
- The console creates the custom resource only; KafkaUsers and rights come
  from the template, so the console needs no KafkaUser rights.
- Exactly once for Snowflake holds per partition, through a sink crash.
- Admins change sources; members read them.
- No em dashes; plain words in the console.

## Left to the builder

- Names of types, packages, endpoints and metrics, within the patterns
  above.
- The quota's value per profile, and how the activity status is computed
  from the per-user rate.
- The gateway's mechanism for learning new users, if rolling it can't keep
  registrations answering.
- How the second decoder is chosen and cached in the engine.
- The console's layout within the existing components, checked at 1280 px
  and narrow widths, light and dark.

## Delivery

Each step is an issue in the milestone, tested on kind end to end.

1. **Gateway: clean paths.** (CHA-104) Reproduced on kind (not reachable
   today), then hardened. Stands alone.
2. **Spike:** (CHA-105) done; its answers are above: compatibility before a
   first version, the key lookup, the per-user produce metrics, and the
   gateway dropping connections while it rolls.
3. **The resource, its user and its rights:** (CHA-106) the CRD, the controller,
   the template's user, rights, quota, Role and registry rendering, the
   compatibility rules, password rotation.
4. **Gateway: several users,** (CHA-107) their rights, the key rule.
5. **Console: adding, viewing and deleting custom sources,** (CHA-108) the list, the
   connection details and `client.properties`, topic badges and guards,
   the checks on topics that already hold data.
6. **Code samples:** (CHA-109) the customer doc with Avro producers in four
   languages, extracted into the console, run on kind.
7. **Activity:** (CHA-110) the per-user rate, telemetry by principal, the status, the
   topology label.
8. **Sink: plain Avro types,** (CHA-111) for both decoders.
9. **Sink: every partition,** (CHA-112) for both kinds, with the partition guard.
10. **Sink: custom sources' topics,** (CHA-113) the second decoder, destinations
    naming a custom source, landing from where a topic joined, resyncs
    from the topic, stopping at and skipping a message that breaks the
    rules, the console's destination flow.
11. **Schema-change warnings** (CHA-114) for custom sources.

Steps 1, 2 and 8 can start at once; 9 doesn't depend on the custom source
and can run beside 3 to 7.
