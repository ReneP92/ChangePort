# Reading your sources' topics

The topics your sources write, [Postgres sources](postgres.md) and
[custom sources](custom-sources.md) alike, hold Avro: each message's key and
value are binary, behind the ID of the schema they were written with. Your
app decodes them with an Avro deserializer, which fetches that schema from
your schema registry. The examples below do, for any source's topic.

For a topic that no source writes, see
[Reading a topic](connecting.md#reading-a-topic) in the connection guide.

## What you need

- **Your cluster's address and credentials,** as for any app that reads:
  see [Your connection details](connecting.md#your-connection-details).
- **The schema registry's address,** which the console's **Connect** page
  shows once you have a source. It takes the same user name and password as
  your cluster.

Your apps read a source's topics, but can't write to them.

## What a message holds

### From a Postgres source

The key is the row's primary key, such as `{"id": 1042}`. The value is the
change, in Debezium's format:

- **`op`** says what happened: `c` for an insert, `u` for an update, `d` for
  a delete, `r` for a row the source copied when the table joined it
  ([How a table is copied](postgres.md#how-a-table-is-copied)), and `t` for
  a `TRUNCATE`, whose message has no key, and neither `before` nor `after`.
- **`after`** is the row after the change, and null for a delete.
- **`before`** is null, but for a delete. By default Postgres logs only the
  primary key of a row it deletes, so only the key's columns of `before` are
  the row's, and the others hold placeholders.
- **`source`** says where in your database the change comes from: its
  `table`, its transaction (`txId`), its place in the log (`lsn`) and when
  it was committed (`ts_ms`).

A delete is followed by a message with the same key and no value, a
tombstone.

**Large values that an update left alone aren't in its message.** Postgres
stores values above about 2 kB, such as a long text, JSON document or array,
apart from their row, and doesn't send them again when an update changes only
other columns. The message then has a header, `__debezium.unavailable.after`,
with those columns' names as a JSON array, such as `["description"]`. Keep the
values you already have for them. If the update changed the row's primary key,
which arrives as a delete and an insert, they are under the old key, which the
insert's header `__debezium.oldkey` holds. What `after` holds instead isn't the
row's value: it may be null, empty, the column's default or the text
`__debezium_unavailable_value`. Most clients give a message's headers beside
its key and value, such as `record.headers()` in Java.

Columns keep their types where Avro has one, such as `bigint` and `text`. A
`numeric` with a precision, such as `numeric(10, 2)`, arrives as a decimal,
which the examples print as its digits, such as `6.50`. One without, whose
scale may differ from row to row, arrives as a record of its `scale` and
its unscaled `value`, a big-endian two's complement integer in bytes: 6.50
is `650` with scale 2. A `timestamptz` arrives as text, such as
`2026-12-21T09:30:00.000000Z`.

### From a custom source

The key and the value are the records your program wrote: the value is the
row as it is now, and a message with a key and no value says the row is gone
([The rules](custom-sources.md#the-rules)).

## Settings that matter

- **Decode with each message's own schema,** as the examples do. A message
  then always decodes, also after its schema changed, and your code sees the
  new shape. With a fixed schema of your own, some changes make messages
  fail to decode, or decode to wrong values
  ([What a change does to the apps that read it](postgres.md#what-a-change-does-to-the-apps-that-read-it)).
- **Read only what was committed** (`isolation.level=read_committed`, which
  clients built on librdkafka do by default). A Postgres source writes in
  transactions, and may write a batch again after one was aborted.
- **Decode longs whole and decimals as numbers.** A Postgres `bigint`, and
  Debezium's timestamps in nanoseconds, are past what a JavaScript number
  holds exactly, and Avro writes a decimal as bytes. The examples decode
  both in every language, which in Go and Node.js takes code of their own.

## Examples

Each program reads a topic as a consumer group, from its oldest message,
prints each message's key and value, and commits its offset once it has
processed it. It runs until you stop it with Ctrl-C, and carries on from
there the next time. They take their settings from environment variables:
`KAFKA_BOOTSTRAP`, `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_CLIENT_RACK`,
`SCHEMA_REGISTRY_URL` and `TOPIC`, which the **Connect** page in the console
fills in for you.

### Java

With Confluent's Avro deserializer, `io.confluent:kafka-avro-serializer`,
which is in Confluent's Maven repository rather than Maven Central and brings
Kafka's client and Avro with it. It reads `client.properties` as it is, and
signs in to the registry with the same user.

```java
// Needs io.confluent:kafka-avro-serializer, from https://packages.confluent.io/maven/
import java.io.FileInputStream;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;

public class Read {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        try (var in = new FileInputStream("client.properties")) {
            config.load(in);
        }
        config.put("group.id", "example-avro-java");
        config.put("auto.offset.reset", "earliest");
        // Commit after processing, not on a timer.
        config.put("enable.auto.commit", "false");
        // Never what an aborted transaction wrote.
        config.put("isolation.level", "read_committed");
        // The availability zone ID your application runs in, such as use1-az1.
        config.put("client.rack", System.getenv("KAFKA_CLIENT_RACK"));
        // Each message with the schema it was written with, which the
        // deserializer fetches from the registry by the ID in the message.
        config.put("key.deserializer", "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        config.put("value.deserializer", "io.confluent.kafka.serializers.KafkaAvroDeserializer");
        config.put("schema.registry.url", System.getenv("SCHEMA_REGISTRY_URL"));
        // The registry takes the same user name and password as Kafka.
        config.put("basic.auth.credentials.source", "SASL_INHERIT");
        // Decimals and timestamps as Java's types rather than as their bytes.
        config.put("avro.use.logical.type.converters", "true");

        var consumer = new KafkaConsumer<GenericRecord, GenericRecord>(config);
        // Ctrl-C ends the wait for messages. Closing the consumer then leaves
        // the group, so that another takes over its partitions at once.
        var main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                main.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        try (consumer) {
            consumer.subscribe(List.of(System.getenv("TOPIC")));
            try {
                while (true) {
                    var records = consumer.poll(Duration.ofSeconds(1));
                    for (var record : records) {
                        // The value is null when the row was deleted.
                        System.out.println("java consumed: " + record.key() + " " + record.value());
                    }
                    if (!records.isEmpty()) {
                        // Processed: now the group may move past them.
                        consumer.commitSync();
                    }
                }
            } catch (WakeupException e) {
                // Ctrl-C may have ended a commit: what was processed is
                // committed before leaving.
                consumer.commitSync();
            }
        }
        System.out.println("java stopped");
    }
}
```

### Python

With [confluent-kafka](https://pypi.org/project/confluent-kafka/) and its
Avro extra (`pip install "confluent-kafka[avro]"`).

```python
import os

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

username = os.environ["KAFKA_USERNAME"]
password = os.environ["KAFKA_PASSWORD"]

# The registry takes the same user name and password as Kafka.
registry = SchemaRegistryClient({
    "url": os.environ["SCHEMA_REGISTRY_URL"],
    "basic.auth.user.info": f"{username}:{password}",
})
# Each message with the schema it was written with, which the deserializer
# fetches from the registry by the ID in the message.
deserialize = AvroDeserializer(registry)

consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": username,
    "sasl.password": password,
    "group.id": "example-avro-python",
    "auto.offset.reset": "earliest",
    # Commit after processing, not on a timer.
    "enable.auto.commit": False,
    # The availability zone ID your application runs in, such as use1-az1.
    "client.rack": os.environ["KAFKA_CLIENT_RACK"],
})
consumer.subscribe([os.environ["TOPIC"]])
try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error() is not None:
            print("python could not read:", message.error())
            continue
        topic = message.topic()
        key = deserialize(message.key(), SerializationContext(topic, MessageField.KEY))
        # None when the row was deleted.
        value = deserialize(message.value(), SerializationContext(topic, MessageField.VALUE))
        print("python consumed:", key, value)
        # Processed: now the group may move past it.
        consumer.commit(message=message, asynchronous=False)
except KeyboardInterrupt:
    print("python stopped")
finally:
    # Leaves the group, so that another takes over its partitions at once.
    consumer.close()
```

### Go

With [franz-go](https://github.com/twmb/franz-go), its schema registry client
and its author's Avro package
(`go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram github.com/twmb/franz-go/pkg/sr github.com/twmb/avro`).
Neither fetches the schemas that a schema refers to, as a Postgres source's
do, so the example fetches them itself. The Avro package refuses a decimal
with a negative scale, which Postgres 15 allows, such as `numeric(5, -2)`.

```go
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"os/signal"

	"github.com/twmb/avro"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
	"github.com/twmb/franz-go/pkg/sr"
)

// decimals decodes decimals, such as a Postgres numeric, to their digits,
// such as 6.50, rather than to a fraction.
var decimals = avro.WithCustomType(avro.CustomType{
	LogicalType: "decimal",
	Decode: func(v any, schema *avro.SchemaNode) (any, error) {
		bytes := v.([]byte)
		unscaled := new(big.Int).SetBytes(bytes)
		// Negative, in two's complement.
		if len(bytes) > 0 && bytes[0]&0x80 != 0 {
			unscaled.Sub(unscaled, new(big.Int).Lsh(big.NewInt(1), uint(8*len(bytes))))
		}
		scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(schema.Scale)), nil)
		return json.Number(new(big.Rat).SetFrac(unscaled, scale).FloatString(schema.Scale)), nil
	},
})

// decoder decodes each message with the schema it was written with, which
// it fetches from the registry by the ID in the message, once.
type decoder struct {
	registry *sr.Client
	schemas  map[int]*avro.Schema
}

// parse parses a schema after the schemas it refers to, such as a Postgres
// source's row record, into types. Each schema needs types of its own, as
// two versions of a record have the same name.
func (d *decoder) parse(ctx context.Context, types *avro.SchemaCache, schema sr.Schema) (*avro.Schema, error) {
	for _, reference := range schema.References {
		referenced, err := d.registry.SchemaByVersion(ctx, reference.Subject, reference.Version)
		if err != nil {
			return nil, err
		}
		if _, err := d.parse(ctx, types, referenced.Schema); err != nil {
			return nil, err
		}
	}
	return types.Parse(schema.Schema, decimals)
}

// decode returns a message's key or value as JSON, or null for none, as
// when a row was deleted.
func (d *decoder) decode(ctx context.Context, message []byte) (string, error) {
	if message == nil {
		return "null", nil
	}
	var header sr.ConfluentHeader
	id, payload, err := header.DecodeID(message)
	if err != nil {
		return "", err
	}
	schema, ok := d.schemas[id]
	if !ok {
		registered, err := d.registry.SchemaByID(ctx, id)
		if err != nil {
			return "", err
		}
		var types avro.SchemaCache
		if schema, err = d.parse(ctx, &types, registered); err != nil {
			return "", err
		}
		d.schemas[id] = schema
	}
	var decoded any
	if _, err := schema.Decode(payload, &decoded); err != nil {
		return "", err
	}
	text, err := json.Marshal(decoded)
	return string(text), err
}

func main() {
	// Ctrl-C ends the wait for messages.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	username, password := os.Getenv("KAFKA_USERNAME"), os.Getenv("KAFKA_PASSWORD")

	// The registry takes the same user name and password as Kafka.
	registry, err := sr.NewClient(sr.URLs(os.Getenv("SCHEMA_REGISTRY_URL")), sr.BasicAuth(username, password))
	if err != nil {
		panic(err)
	}
	decoder := &decoder{registry: registry, schemas: map[int]*avro.Schema{}}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP")),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: username, Pass: password}.AsSha512Mechanism()),
		kgo.ConsumerGroup("example-avro-go"),
		kgo.ConsumeTopics(os.Getenv("TOPIC")),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Commit after processing, not on a timer.
		kgo.DisableAutoCommit(),
		// The group hands no partition on between a poll and its commit, so
		// that no other consumer processes the same messages meanwhile.
		kgo.BlockRebalanceOnPoll(),
		// Never what an aborted transaction wrote.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		// The availability zone ID your application runs in, such as use1-az1.
		kgo.Rack(os.Getenv("KAFKA_CLIENT_RACK")),
	)
	if err != nil {
		panic(err)
	}
	// Leaves the group, so that another takes over its partitions at once.
	defer consumer.CloseAllowingRebalance()

	for {
		// Few at a time, as the group waits for them, and so does Ctrl-C.
		fetches := consumer.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			fmt.Println("go stopped")
			return
		}
		if err := fetches.Err(); err != nil {
			panic(err)
		}
		records := fetches.Records()
		for _, record := range records {
			// Fetches a schema the first time, also when stopped meanwhile.
			key, err := decoder.decode(context.Background(), record.Key)
			if err != nil {
				panic(err)
			}
			value, err := decoder.decode(context.Background(), record.Value)
			if err != nil {
				panic(err)
			}
			fmt.Println("go consumed:", key, value)
		}
		// Processed: now the group may move past them, also when stopped
		// meanwhile.
		if err := consumer.CommitRecords(context.Background(), records...); err != nil {
			panic(err)
		}
		consumer.AllowRebalance()
	}
}
```

### Node.js

With Confluent's
[JavaScript client](https://www.npmjs.com/package/@confluentinc/kafka-javascript),
its schema registry client and [avsc](https://www.npmjs.com/package/avsc), the
Avro package it decodes with
(`npm install @confluentinc/kafka-javascript @confluentinc/schemaregistry avsc@5`).

```js
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;
const {
  AvroDeserializer,
  SchemaRegistryClient,
  SerdeType,
} = require("@confluentinc/schemaregistry");
const avro = require("avsc");

// Longs as BigInt, as a number can't hold every long, such as Debezium's
// timestamps in nanoseconds, and avsc refuses to round them.
const longs = avro.types.LongType.__with({
  fromBuffer: (buffer) => buffer.readBigInt64LE(),
  toBuffer: (n) => {
    const buffer = Buffer.alloc(8);
    buffer.writeBigInt64LE(BigInt(n));
    return buffer;
  },
  fromJSON: BigInt,
  toJSON: Number,
  isValid: (n) => typeof n === "bigint",
  compare: (a, b) => (a === b ? 0 : a < b ? -1 : 1),
});

// Decimals, such as a Postgres numeric, as their digits, such as "6.50",
// rather than as Avro's bytes.
class Decimal extends avro.types.LogicalType {
  constructor(schema, opts) {
    super(schema, opts);
    this.scale = schema.scale ?? 0;
  }
  _fromValue(bytes) {
    const unscaled = BigInt.asIntN(8 * bytes.length, BigInt(`0x${bytes.toString("hex") || "0"}`));
    if (this.scale <= 0) {
      return (unscaled * 10n ** BigInt(-this.scale)).toString();
    }
    const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(this.scale + 1, "0");
    const point = digits.length - this.scale;
    return `${unscaled < 0n ? "-" : ""}${digits.slice(0, point)}.${digits.slice(point)}`;
  }
  _toValue() {
    throw new Error("only for reading");
  }
}

// The deserializer, but parsing each schema a schema refers to after the
// schemas that one refers to in turn, such as Debezium's
// VariableScaleDecimal, which a Postgres source's row record refers to:
// the client's own order, the other way round, fails on such a chain.
class Deserializer extends AvroDeserializer {
  async resolveReferences(client, schema, deps, format) {
    for (const reference of schema.references ?? []) {
      const referenced = await client.getSchemaMetadata(
        reference.subject,
        reference.version,
        true,
        format,
      );
      await this.resolveReferences(client, referenced, deps, format);
      deps.set(reference.name, referenced.schema);
    }
  }
}

const username = process.env.KAFKA_USERNAME;
const password = process.env.KAFKA_PASSWORD;

async function main() {
  // The registry takes the same user name and password as Kafka.
  const registry = new SchemaRegistryClient({
    baseURLs: [process.env.SCHEMA_REGISTRY_URL],
    basicAuthCredentials: { credentialsSource: "USER_INFO", userInfo: `${username}:${password}` },
  });
  // Each message with the schema it was written with, which the
  // deserializers fetch from the registry by the ID in the message.
  const types = {
    typeHook: (schema) => (schema === "long" || schema.type === "long" ? longs : undefined),
    logicalTypes: { decimal: Decimal },
  };
  const keys = new Deserializer(registry, SerdeType.KEY, types);
  const values = new Deserializer(registry, SerdeType.VALUE, types);

  const consumer = new Kafka({
    "bootstrap.servers": process.env.KAFKA_BOOTSTRAP,
    "security.protocol": "sasl_ssl",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": username,
    "sasl.password": password,
    "group.id": "example-avro-node",
    "auto.offset.reset": "earliest",
    // Commit after processing, not on a timer.
    "enable.auto.commit": false,
    // The availability zone ID your application runs in, such as use1-az1.
    "client.rack": process.env.KAFKA_CLIENT_RACK,
  }).consumer();
  await consumer.connect();
  // Ctrl-C leaves the group, so that another takes over its partitions at once.
  process.once("SIGINT", async () => {
    await consumer.disconnect();
    console.log("node stopped");
  });
  await consumer.subscribe({ topics: [process.env.TOPIC] });
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      // null for a Postgres source's truncate, which has no key.
      const key = message.key && (await keys.deserialize(topic, message.key));
      // null when the row was deleted.
      const value = message.value && (await values.deserialize(topic, message.value));
      console.log("node consumed:", key, value);
      // Processed: now the group may move past it.
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
}

main().catch((err) => {
  // Not err itself: after a failed connection it holds the request to the
  // registry, with the password.
  console.error(err.stack);
  process.exit(1);
});
```

## If your app can't read

- **"Invalid magic byte", "Unknown magic byte!", "does not have the expected
  magic byte", or "Invalid buffer" in Node.js:** the message wasn't written with a schema from the registry, as
  messages a custom source's topic held before it joined may not be
  ([The rules](custom-sources.md#the-rules)). The examples stop there, but
  for Node.js's, whose client tries the message again and again. Skip such
  messages in your code, or move the group past them
  ([Moving a group](consumer-groups.md#moving-a-group)).
- **"potential precision loss" in Node.js:** a long is past what a number
  holds. Decode longs as `BigInt`, as the example does.
- **It can't connect at all:** see
  [If you cannot connect](connecting.md#if-you-cannot-connect).
