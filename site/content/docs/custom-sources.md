# Custom sources

A custom source is a program of your own that writes data into topics: a
service that publishes its orders, a job that loads a file, a script that
polls an API. It runs wherever you like. Changeport gives it a Kafka user of
its own, which may write its topics and nothing else, and holds its messages
to a few rules, so that whoever reads them can rely on their shape.

For a Postgres database you need no program:
[a Postgres source](postgres.md) streams its tables. For a program that
writes something other than Avro, see
[Connecting to your Kafka cluster](connecting.md), and for one that reads
your sources' topics, [Reading your sources' topics](reading-sources.md).

## Adding a source

Admins add a source from **Sources** in the console: **Add source**, then
**Your own program**. Give it a name and the topics it writes, which you pick
or create on the way. Several sources may write the same topic, and one
source may write up to 50.

The source's page then shows how your program connects:

- **The bootstrap address,** the same as for the rest of your apps.
- **Its own user,** `source-` and the source's name. Admins download its
  `client.properties`, which holds the password, and can rotate the password
  there. The old one stops within a minute.
- **The schema registry's address,** which takes the same user name and
  password.

Wait while the page says **Almost ready** before you start your program: after
you add a source, give it another topic or rotate its password, the schema
registry takes a minute or two to learn what is new, and may refuse it until
then. After a new topic, programs that already run keep writing the ones they
had.

From then on only sources write those topics. Your `admin` user still reads
them and changes their settings, but Kafka refuses its messages. Move a
program that writes a topic as `admin` to the source's user before you add
the topic, or it stops writing.

## Seeing whether it writes

The source's page and the list of sources say what it does:

- **Waiting:** nothing is written as its user yet.
- **Writing,** with the bytes a second over the last 2 minutes.
- **Idle,** with when it last wrote.

The status comes from the brokers, so it counts every program that writes as
the source's user, and shows a new write within a minute. Per topic, the page
also shows the bytes and records a second, the errors, and the programs
writing it by their `client.id`, from programs that report them: Java
clients from 3.7, such as the Java example below. Clients built on
librdkafka, such as the Python and Node.js examples', and the Go example's
franz-go don't, so their source shows in the status alone. Give each Java
program a `client.id` of its own to tell them apart.

## The rules

Your program's serializer follows most of these by itself.

- **Messages are Avro.** The key and the value are each an Avro record, and
  the serializer registers their schemas under the topic's name, as
  `<topic>-key` and `<topic>-value`. That is every serializer's default
  (`TopicNameStrategy`); the registry refuses any other name.
- **The key says which row a message is about,** such as an order's ID, and
  the value is that row as it is now, whole, with the key's fields in it.
- **The key's schema never changes.** Its fields are what tells one row from
  another, so the registry refuses a second version. To change the key,
  write to a new topic.
- **The value's schema changes only in ways every reader survives.** Old
  programs must read new messages and new programs old ones, across all
  versions (`FULL_TRANSITIVE`). Adding or removing a field is fine when it
  has a default. The registry refuses the rest, such as a new field without
  a default or a changed type, and your program gets the error before it
  writes anything. A few changes it accepts still hurt readers:
  [Changing a topic's schema](#changing-a-topics-schema) lists them.
- **A null value deletes.** A message with a key and no value says the row is
  gone.
- **Topics keep every message** for their retention: a compacted topic can't
  join a source.

A topic that already holds messages may join, unless its schemas already
break these rules, such as a key with two versions: the console then says
which one. Messages from before it joined were never held to the rules, and
the source's page says so.

## Changing a topic's schema

When your program writes with a changed value schema, its serializer registers
a new version under `<topic>-value`. The registry checks that readers on
either version can decode the other's messages, but not that they read what
you meant. So a few changes pass its check and still hurt the apps that read
the topic, and Changeport tells you about those.

### What a change does to the apps that read it

This is for apps that read with a fixed schema, such as classes generated
from the topic's schema. Apps that decode each message with its own schema,
as Confluent's deserializers do by default, always read the right values, but
your code sees the new shape, such as a renamed field under its new name.

| Change to the value's schema                                                                                        | An app on the previous schema, reading new messages | An app on the new schema, reading older ones         | The console shows it |
| ------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- | ---------------------------------------------------- | -------------------- |
| Add a field with a default                                                                                          | Reads them                                          | Reads them, with the default                         | Under Changes        |
| Remove a field that has a default                                                                                   | Reads them, with the default                        | Reads them                                           | Under Changes        |
| Change a field's default                                                                                            | Reads them                                          | Reads them                                           | Under Changes        |
| Give a decimal more digits, at the same scale                                                                       | Reads them                                          | Reads them                                           | Under Changes        |
| Give a decimal fewer digits, at the same scale                                                                      | Reads them                                          | Can meet a value too wide for its type               | As caution           |
| Add a value to an enum that has a default                                                                           | Reads the new value as the enum's default           | Reads them                                           | As caution           |
| Rename a field that has a default                                                                                   | Reads the field's default                           | Reads the field's default                            | As dangerous         |
| Change the scale of a decimal, such as 2 to 4                                                                       | Can read 6.50 as 650.00, without an error           | Can read 6.50 as 0.0650, without an error            | As dangerous         |
| Change what a number means, such as a time from milliseconds to microseconds, or a plain `long` to a timestamp      | Can read another value, without an error            | Can read another value, without an error             | As dangerous         |
| Change `bytes` to `string`, or back                                                                                 | Reads the new values as `bytes`, without an error   | Reads the older values as `string`, without an error | As dangerous         |
| Add a field without a default, remove one that has none, or change a type in any other way, such as `int` to `long` | Never sees one: the registry refuses it             | Never sees one                                       | Not at all           |

A renamed field is one removed and one of the same type added in the same
version, which is how a rename looks in Avro. When the version adds or removes
other fields too, Changeport can't tell which became which: it shows them under
Changes as added and removed, without an alert. Naming the old field in the new
one's `aliases` lets apps on the new schema read older messages, but not apps
on the previous schema new ones. The same goes for fields of a record inside
the value, which the console names after their record, such as `Address.zip`.

### How Changeport tells you

- **Every change** shows under Changes on the topic's page, and on the page
  of each consumer group that reads it, within about two minutes.
- **Changes that can hurt your apps,** caution and worse, show on the
  source's page under their topic, with the consumer groups that read it. A
  topic that several sources write shows them on each source's page.
- **Breaking and dangerous changes** raise an alert, one per topic, which
  admins can turn off. See [A topic's change can break
  consumers](alerts.md#a-topics-change-can-break-consumers).
- **Once the apps handle a change,** an admin acknowledges it on the source's
  page, once for every source that writes the topic.

Changeport follows a topic's schemas from when it joins its first source. What
changed before then doesn't show, and once no source writes the topic, its
changes go.

Going back to an earlier schema shows nothing new either, as the registry
already has it as an earlier version. Apps that had moved to the later schema
then read the same way as with older messages in the table above.

### Making a change safely

- **Add, don't change.** To change a field's type or scale, or rename it, add
  a new field with a default and write both. Move your apps to the new one,
  then remove the old one, which needs a default as well.
- **Give every field a default** that you may want to remove one day. A field
  without one stays in the topic's schema for good.
- **Never change the scale of a decimal in place.** Apps on either schema can
  read the other's values wrong, without an error.
- **Give an enum a default** before you add values to it, and make sure your
  apps handle that default.
- **To change the key,** or anything else the registry refuses, write to a new
  topic, and move your apps to it.

## Landing its topics in Snowflake

A [Snowflake destination](snowflake.md#a-custom-sources-topics) keeps a
source's topics as warehouse tables, merged by the key: admins choose
**Add a Snowflake destination** on the source's page, and pick its topics.
Each topic lands from where it joined the source. A message that breaks the
rules above stops its table at it until you fix what wrote it and skip the
message, and the source's page lists the tables that stopped. While a
destination lands a topic, the topic keeps its partitions. A topic you
remove from the source and add back goes on landing, unless something wrote
to it meanwhile: then its table waits for a resync, which lands what was
written since it joined again.

## Settings that matter

### One partitioner for every writer

A key's messages stay in order only while they all go to the same partition.
Which one that is, the client decides from the key, and clients differ:
Java's client and Go's franz-go hash it one way (murmur2), while clients
built on librdkafka, such as confluent-kafka for Python, Node.js and Go, use
another by default. Two programs with different clients would then send the
same order to different partitions, and its changes could be read out of
order.

So tell librdkafka's clients to use Java's way, with
`partitioner=murmur2_random`. The examples below do. With any other client,
check how it picks a partition first. Set it even if all your programs are in
Python today: changing it later moves keys to other partitions.

### Transactions

A source may use transactions, for writing several messages or none. Start
the `transactional.id` with the source's name and a dot, such as
`shop.writer-1` for a source named `shop`: Kafka refuses any other.

### Delivery guarantees

The examples wait for every up-to-date copy (`acks=all`) and write with
idempotence on, so that a retry never writes a message twice
([Delivery guarantees](delivery-guarantees.md)).

## Examples

Each example writes an order, then deletes it. They take their settings from
environment variables: `KAFKA_BOOTSTRAP`, `KAFKA_USERNAME`,
`KAFKA_PASSWORD`, `SCHEMA_REGISTRY_URL` and `TOPIC`, which the source's page
in the console fills in for you.

**Try them on a topic made for it.** Running one gives its topic an order's
key, and [a topic's key never changes](#the-rules). They share one key and
one value schema, so one topic will do for all of them. For a topic of your
own, put your schemas in place of the order's before the first run.

### Java

With Confluent's Avro serializer, `io.confluent:kafka-avro-serializer`, which
is in Confluent's Maven repository rather than Maven Central and brings
Kafka's client and Avro with it. It reads the source's `client.properties` as
it is, and signs in to the registry with the same user.

```java
// Needs io.confluent:kafka-avro-serializer, from https://packages.confluent.io/maven/
import java.io.FileInputStream;
import java.util.Properties;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class Example {
    static final Schema KEY = new Schema.Parser().parse("""
        {"type": "record", "name": "OrderKey", "fields": [
          {"name": "order_id", "type": "long"}
        ]}""");
    static final Schema VALUE = new Schema.Parser().parse("""
        {"type": "record", "name": "Order", "fields": [
          {"name": "order_id", "type": "long"},
          {"name": "customer", "type": "string"},
          {"name": "total_cents", "type": "long"}
        ]}""");

    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        try (var in = new FileInputStream("client.properties")) {
            config.load(in);
        }
        // Every in-sync replica has it before it counts as sent, and a retry
        // never writes it twice.
        config.put("acks", "all");
        config.put("enable.idempotence", "true");
        config.put("key.serializer", "io.confluent.kafka.serializers.KafkaAvroSerializer");
        config.put("value.serializer", "io.confluent.kafka.serializers.KafkaAvroSerializer");
        config.put("schema.registry.url", System.getenv("SCHEMA_REGISTRY_URL"));
        // The registry takes the same user name and password as Kafka.
        config.put("basic.auth.credentials.source", "SASL_INHERIT");

        String topic = System.getenv("TOPIC");
        long orderId = 1042;
        GenericRecord key = new GenericData.Record(KEY);
        key.put("order_id", orderId);
        GenericRecord value = new GenericData.Record(VALUE);
        value.put("order_id", orderId);
        value.put("customer", "Ada");
        value.put("total_cents", 2599L);

        try (var producer = new KafkaProducer<GenericRecord, GenericRecord>(config)) {
            // The row as it is now.
            producer.send(new ProducerRecord<>(topic, key, value)).get();
            // A key without a value deletes the row.
            producer.send(new ProducerRecord<>(topic, key, null)).get();
        }
        System.out.println("java wrote and deleted order " + orderId);
    }
}
```

### Python

With [confluent-kafka](https://pypi.org/project/confluent-kafka/) and its
Avro extra (`pip install "confluent-kafka[avro]"`).

```python
import os

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

KEY = """
{"type": "record", "name": "OrderKey", "fields": [
  {"name": "order_id", "type": "long"}
]}"""
VALUE = """
{"type": "record", "name": "Order", "fields": [
  {"name": "order_id", "type": "long"},
  {"name": "customer", "type": "string"},
  {"name": "total_cents", "type": "long"}
]}"""

username = os.environ["KAFKA_USERNAME"]
password = os.environ["KAFKA_PASSWORD"]
topic = os.environ["TOPIC"]

# The registry takes the same user name and password as Kafka.
registry = SchemaRegistryClient({
    "url": os.environ["SCHEMA_REGISTRY_URL"],
    "basic.auth.user.info": f"{username}:{password}",
})
serialize_key = AvroSerializer(registry, KEY)
serialize_value = AvroSerializer(registry, VALUE)

producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": username,
    "sasl.password": password,
    # Every in-sync replica has it before it counts as sent, and a retry
    # never writes it twice.
    "acks": "all",
    "enable.idempotence": True,
    # The partition Java's client picks for a key: every writer of a
    # topic must send a key to the same one, or its order is lost.
    "partitioner": "murmur2_random",
})


def delivered(error, message):
    if error is not None:
        raise SystemExit(f"not delivered: {error}")


order_id = 1042
key = serialize_key({"order_id": order_id}, SerializationContext(topic, MessageField.KEY))
value = serialize_value(
    {"order_id": order_id, "customer": "Ada", "total_cents": 2599},
    SerializationContext(topic, MessageField.VALUE),
)
# The row as it is now.
producer.produce(topic, key=key, value=value, on_delivery=delivered)
# A key without a value deletes the row.
producer.produce(topic, key=key, value=None, on_delivery=delivered)
if producer.flush(30) != 0:
    raise SystemExit("not delivered")
print("python wrote and deleted order", order_id)
```

### Go

With [franz-go](https://github.com/twmb/franz-go), its schema registry client
and its author's Avro package
(`go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram github.com/twmb/franz-go/pkg/sr github.com/twmb/avro`).

```go
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"time"

	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"github.com/twmb/franz-go/pkg/sr"
)

const keySchema = `
{"type": "record", "name": "OrderKey", "fields": [
  {"name": "order_id", "type": "long"}
]}`

const valueSchema = `
{"type": "record", "name": "Order", "fields": [
  {"name": "order_id", "type": "long"},
  {"name": "customer", "type": "string"},
  {"name": "total_cents", "type": "long"}
]}`

type OrderKey struct {
	OrderID int64 `avro:"order_id"`
}

type Order struct {
	OrderID    int64  `avro:"order_id"`
	Customer   string `avro:"customer"`
	TotalCents int64  `avro:"total_cents"`
}

// register registers a type's schema under a subject, and has serde encode
// values of the type with it.
func register[T any](ctx context.Context, registry *sr.Client, serde *sr.Serde, subject, text string) {
	schema := avro.MustParse(text)
	registered, err := registry.CreateSchema(ctx, subject, sr.Schema{Schema: text, Type: sr.TypeAvro})
	if err != nil {
		panic(err)
	}
	var value T
	serde.Register(registered.ID, value, sr.EncodeFn(func(v any) ([]byte, error) {
		return schema.Encode(v)
	}))
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	username, password, topic := os.Getenv("KAFKA_USERNAME"), os.Getenv("KAFKA_PASSWORD"), os.Getenv("TOPIC")

	// The registry takes the same user name and password as Kafka.
	registry, err := sr.NewClient(sr.URLs(os.Getenv("SCHEMA_REGISTRY_URL")), sr.BasicAuth(username, password))
	if err != nil {
		panic(err)
	}
	var serde sr.Serde
	register[OrderKey](ctx, registry, &serde, topic+"-key", keySchema)
	register[Order](ctx, registry, &serde, topic+"-value", valueSchema)

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP")),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: username, Pass: password}.AsSha512Mechanism()),
		// Every in-sync replica has it before it counts as sent; franz-go
		// is idempotent unless told otherwise, so a retry never writes it
		// twice.
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		panic(err)
	}
	defer producer.Close()

	orderID := int64(1042)
	key := serde.MustEncode(OrderKey{OrderID: orderID})
	value := serde.MustEncode(Order{OrderID: orderID, Customer: "Ada", TotalCents: 2599})
	if err := producer.ProduceSync(ctx,
		// The row as it is now.
		&kgo.Record{Topic: topic, Key: key, Value: value},
		// A key without a value deletes the row.
		&kgo.Record{Topic: topic, Key: key, Value: nil},
	).FirstErr(); err != nil {
		panic(err)
	}
	fmt.Println("go wrote and deleted order", orderID)
}
```

### Node.js

With Confluent's
[JavaScript client](https://www.npmjs.com/package/@confluentinc/kafka-javascript)
and its schema registry client
(`npm install @confluentinc/kafka-javascript @confluentinc/schemaregistry`).

```js
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;
const { AvroSerializer, SchemaRegistryClient, SerdeType } = require("@confluentinc/schemaregistry");

const keySchema = `
{"type": "record", "name": "OrderKey", "fields": [
  {"name": "order_id", "type": "long"}
]}`;
const valueSchema = `
{"type": "record", "name": "Order", "fields": [
  {"name": "order_id", "type": "long"},
  {"name": "customer", "type": "string"},
  {"name": "total_cents", "type": "long"}
]}`;

const username = process.env.KAFKA_USERNAME;
const password = process.env.KAFKA_PASSWORD;
const topic = process.env.TOPIC;

async function main() {
  // The registry takes the same user name and password as Kafka.
  const registry = new SchemaRegistryClient({
    baseURLs: [process.env.SCHEMA_REGISTRY_URL],
    basicAuthCredentials: { credentialsSource: "USER_INFO", userInfo: `${username}:${password}` },
  });
  const keyId = await registry.register(`${topic}-key`, { schemaType: "AVRO", schema: keySchema });
  const valueId = await registry.register(`${topic}-value`, {
    schemaType: "AVRO",
    schema: valueSchema,
  });
  const keys = new AvroSerializer(registry, SerdeType.KEY, { useSchemaId: keyId });
  const values = new AvroSerializer(registry, SerdeType.VALUE, { useSchemaId: valueId });

  const producer = new Kafka({
    "bootstrap.servers": process.env.KAFKA_BOOTSTRAP,
    "security.protocol": "sasl_ssl",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": username,
    "sasl.password": password,
    // Every in-sync replica has it before it counts as sent, and a retry
    // never writes it twice.
    acks: "all",
    "enable.idempotence": true,
    // The partition Java's client picks for a key: every writer of a
    // topic must send a key to the same one, or its order is lost.
    partitioner: "murmur2_random",
  }).producer();
  await producer.connect();

  const orderId = 1042;
  const key = await keys.serialize(topic, { order_id: orderId });
  const value = await values.serialize(topic, {
    order_id: orderId,
    customer: "Ada",
    total_cents: 2599,
  });
  await producer.send({
    topic,
    messages: [
      // The row as it is now.
      { key, value },
      // A key without a value deletes the row.
      { key, value: null },
    ],
  });
  await producer.disconnect();
  console.log("node wrote and deleted order", orderId);
}

main().catch((err) => {
  // Not err itself: after a failed connection it holds the request to the
  // registry, with the password.
  console.error(err.stack);
  process.exit(1);
});
```

## If your program is refused

- **`TopicAuthorizationException`, or "Topic authorization failed":** the
  topic isn't one of the source's, or your program signs in as `admin`
  rather than as the source's user. The source's page lists its topics.
- **"can't change: its fields are what destinations merge rows by":** your
  program registers another key schema than the topic has. Write to a new
  topic.
- **The registry answers 409 about a value:** the new version breaks a reader
  of an old one. Give new fields a default, and don't change a field's type.
- **`TransactionalIdAuthorizationException`:** start the `transactional.id`
  with the source's name and a dot.
- **"invalid credentials", or 401 from the registry:** the password was
  rotated, or the `client.properties` is another user's, such as `admin`'s.
  Download it again from the source's page. A source that still says **Almost
  ready** is one the registry doesn't fully know yet: wait until it is ready.
- **429 from the registry:** too many sign-ins failed from your program's
  address. Fix its credentials, and try again after 5 minutes.
