# Connecting to your Kafka cluster

Your Changeport cluster speaks the Kafka protocol, so any Kafka client works.
It accepts TLS connections with a user name and password (SASL_SSL with
SCRAM-SHA-512) on port 9094, from anywhere on the internet.

## Your connection details

In the Changeport console, an admin of your organization opens **Connect**
under your environment in the sidebar and downloads `client.properties`. It
holds everything a client needs:

```properties
bootstrap.servers=bootstrap.<your-cluster-id>.kafka.changeport.<tld>:9094
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="...";
```

- **Bootstrap address:** clients connect to it first and then to each broker
  by its own name. Use the name, never an IP address: the brokers' TLS
  certificate is for the names.
- **User:** `admin` may create, read, write and delete every topic and
  consumer group of your cluster, and use transactions. Keep the password
  out of source control, for example in your platform's secret store.
- **Apps that write:** give each a user of its own rather than `admin`, by
  adding it as a [custom source](custom-sources.md) under **Sources**. For
  what a custom source doesn't take, such as JSON, see
  [Writing to a topic](#writing-to-a-topic).
- **TLS certificate:** issued by Let's Encrypt, which every mainstream
  operating system and language runtime trusts, so clients need no
  certificate configuration.

## Settings that matter

### Keep the default retries

Leave your producers' retry settings at their defaults: Kafka clients retry a
failed send until `delivery.timeout.ms` (two minutes in Java, five in
librdkafka-based clients) has passed. That is what carries your producers
through an availability zone outage or a broker restart without losing or
duplicating messages: with the default `acks=all` and idempotence, the retried
sends land exactly once.

Do not set `retries` to a small number. Our failover tests show the
difference: Kafka's own console producer retries only 3 times by default,
and that turns a zone outage into failed sends, while producers with the
default settings deliver every message. For more than a quick test with it,
pass `--command-property retries=2147483647`.

### Set `client.rack` on consumers

Clusters with three availability zones (the production profile) keep a copy
of every partition in each zone. A consumer that sets `client.rack` to the
availability zone it runs in reads from the copy in its own zone, which is
faster and avoids AWS's cross-zone transfer charges.

Use the **zone ID**, such as `use1-az1`, not the zone name such as
`us-east-1a`: zone names are mapped differently in every AWS account, so
your `us-east-1a` may be a different zone from ours, while zone IDs are the
same everywhere. To see how your account maps them:

```bash
aws ec2 describe-availability-zones --region us-east-1 \
  --query 'AvailabilityZones[].[ZoneName,ZoneId]' --output table
```

On EC2, an instance can read its own zone ID from the instance metadata
service:

```bash
token=$(curl -sX PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')
curl -s -H "X-aws-ec2-metadata-token: $token" http://169.254.169.254/latest/meta-data/placement/availability-zone-id
```

Outside AWS, or if you are unsure, leave `client.rack` unset: consumers then
read from each partition's leader, which works everywhere.

### Commit offsets after processing

A consumer group remembers how far it got by committing offsets. Commit a
message's offset only once you have processed it: commit first and crash
before processing, and the group moves on without it. Kafka clients commit
by themselves by default (`enable.auto.commit`), every few seconds. The Java
client commits the offsets of what earlier polls returned, which is safe
only while you finish each message before polling again, on the same
thread. librdkafka-based clients (Python, Node.js) and franz-go commit in
the background what a poll returned, even while you are still processing
it. The examples below turn automatic commits off and commit after
processing, which is safe in every client.

Committing after processing means a consumer that crashes in between
processes those messages again when it restarts, so make processing safe to
repeat where that matters, for example by writing with the message's key.
Changeport cannot see when your consumers commit, so this is on you
([Delivery guarantees](delivery-guarantees.md#reading-at-least-once)).

### Use keys for order

Kafka keeps messages in order within a partition, not across a topic.
Messages with the same key always go to the same partition, so a key's
messages are read in the order they were written: use the ID of what a
message is about, such as an order ID, as its key. Messages without a key
are spread over the partitions, with no order between them.

Clients differ in which partition they pick for a key, so programs that
write the same topic with different clients need the same setting
([One partitioner for every writer](custom-sources.md#one-partitioner-for-every-writer)).
The examples below have it.

Adding partitions to a topic sends a key's new messages to another partition
than its earlier ones, so for a while they may be read out of order; the
console says so before you add them
([Adding partitions](topics.md#adding-partitions)). A key with few values,
such as a country, loads some partitions more than others, which the
diagnoses flag as a [hot partition](troubleshooting/hot-partition.md).

### Keep messages small

Topics accept messages of up to 1 MB (`max.message.bytes`), and producers
send up to 1 MB at once (`max.request.size`). Keep large payloads, such as
files or images, in object storage such as S3, and send a message that
refers to them. The diagnoses flag messages refused for their size, and the
producers that sent them.

### Delivery guarantees

Producers in the examples below say outright what current clients already
default to: `acks=all`, so that a message counts as sent once every in-sync
replica has it, and idempotence, so that a retry after a lost answer never
writes a message twice. Say it in your code too: older clients, and
librdkafka-based ones such as the Python and Node.js clients, are not
idempotent unless told to be, and the Java client turns idempotence off
silently when another setting conflicts with it, such as `acks=1`.

Idempotence covers one producer's retries. For **exactly once** from one
topic to another, a consumer that reads, processes and writes in a
transaction commits its input's offsets and its output together, or neither
([below](#exactly-once-read-process-write)). That holds end to end only
with the help of the consumers downstream:

- They read with `isolation.level=read_committed`, so that they never see
  what an aborted transaction wrote. The Java client and franz-go read
  uncommitted messages unless told otherwise, so their examples below say
  it; librdkafka-based clients read committed ones by default. Postgres
  sources write in transactions too ([Postgres sources](postgres.md)).
- What processing does outside Kafka, such as writing to a database or
  sending an email, is not part of the transaction: a transaction aborted
  and tried again does it twice. Make such writes safe to repeat, for
  example keyed by the message's topic, partition and offset.

A transaction left open, by a producer that hangs or stops without
aborting, holds back every `read_committed` consumer of its partitions
until Kafka aborts it, after the producer's `transaction.timeout.ms` (a
minute by default in Java and librdkafka-based clients, 40 seconds in
franz-go). The console shows open transactions and diagnoses one
that hangs
([Transactions that stay open](delivery-guarantees.md#transactions-that-stay-open)).

## Examples

The programs below take the connection details from environment variables:
`KAFKA_BOOTSTRAP`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `TOPIC`, and those
that read also `KAFKA_CLIENT_RACK`. The console's **Connect** page fills them
in for you. Save each program in a file of its own.

## Reading a topic

Each program reads a topic as a consumer group, from its oldest message, and
commits a message's offset once it has processed it. It runs until you stop
it with Ctrl-C, and carries on from there the next time. They print messages
as text: for a source's topics, which hold Avro, see
[Reading your sources' topics](reading-sources.md).

### Java

The Java client reads `client.properties` as it is.

```java
import java.io.FileInputStream;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;

public class Read {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        try (var in = new FileInputStream("client.properties")) {
            config.load(in);
        }
        config.put("group.id", "example-java");
        config.put("auto.offset.reset", "earliest");
        // Commit after processing, not on a timer.
        config.put("enable.auto.commit", "false");
        // Never what an aborted transaction wrote.
        config.put("isolation.level", "read_committed");
        // The availability zone ID your application runs in, such as use1-az1.
        config.put("client.rack", System.getenv("KAFKA_CLIENT_RACK"));
        config.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        config.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        var consumer = new KafkaConsumer<String, String>(config);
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
                        System.out.println("java consumed: " + record.value());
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

Spring Boot takes the same properties under `spring.kafka.properties.*`, for
example `spring.kafka.properties.sasl.mechanism=SCRAM-SHA-512`.

### Python

With [confluent-kafka](https://pypi.org/project/confluent-kafka/)
(`pip install confluent-kafka`). Note that librdkafka spells the mechanism
setting `sasl.mechanisms`.

```python
import os

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": os.environ["KAFKA_USERNAME"],
    "sasl.password": os.environ["KAFKA_PASSWORD"],
    "group.id": "example-python",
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
        value = message.value()
        print("python consumed:", None if value is None else value.decode(errors="replace"))
        # Processed: now the group may move past it.
        consumer.commit(message=message, asynchronous=False)
except KeyboardInterrupt:
    print("python stopped")
finally:
    # Leaves the group, so that another takes over its partitions at once.
    consumer.close()
```

### Go

With [franz-go](https://github.com/twmb/franz-go)
(`go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram`).

```go
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func main() {
	// Ctrl-C ends the wait for messages.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP")),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: os.Getenv("KAFKA_USERNAME"), Pass: os.Getenv("KAFKA_PASSWORD")}.AsSha512Mechanism()),
		kgo.ConsumerGroup("example-go"),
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
			fmt.Println("go consumed:", string(record.Value))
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
[JavaScript client](https://www.npmjs.com/package/@confluentinc/kafka-javascript)
(`npm install @confluentinc/kafka-javascript`), which is built on librdkafka
and takes the same settings as the Python client.

```js
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;

async function main() {
  const consumer = new Kafka({
    "bootstrap.servers": process.env.KAFKA_BOOTSTRAP,
    "security.protocol": "sasl_ssl",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": process.env.KAFKA_USERNAME,
    "sasl.password": process.env.KAFKA_PASSWORD,
    "group.id": "example-node",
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
      console.log("node consumed:", message.value && message.value.toString());
      // Processed: now the group may move past it.
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
      ]);
    },
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
```

### Command line

Kafka's own tools take `client.properties` with `--command-config`. The
first command lists your topics, the second prints one's messages from the
oldest, until you stop it with Ctrl-C:

```bash
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config client.properties --list
kafka-console-consumer.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config client.properties --topic "$TOPIC" --from-beginning
```

Older versions of the console consumer take it with `--consumer.config`.

## Writing to a topic

**Can your app write Avro? Add it as a [custom source](custom-sources.md)
instead.** It then gets a Kafka user of its own, which writes its topics and
nothing else, and its page in the console has examples like these.

These programs are for the apps a custom source doesn't take: those that
write other formats, such as JSON or plain text, or write to compacted
topics. They write as `admin`, so keep them to topics no source writes:
Kafka refuses the rest. Each writes one message, which the topic's consumers
read like any other.

### Java

```java
import java.io.FileInputStream;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class Write {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        try (var in = new FileInputStream("client.properties")) {
            config.load(in);
        }
        // Every in-sync replica has it before it counts as sent, and a retry
        // never writes it twice.
        config.put("acks", "all");
        config.put("enable.idempotence", "true");
        config.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        config.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        try (var producer = new KafkaProducer<String, String>(config)) {
            producer.send(new ProducerRecord<>(System.getenv("TOPIC"), "order-1", "hello from Java")).get();
        }
        System.out.println("java produced: hello from Java");
    }
}
```

### Python

With the same client as for reading (`pip install confluent-kafka`).

```python
import os

from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": os.environ["KAFKA_USERNAME"],
    "sasl.password": os.environ["KAFKA_PASSWORD"],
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
    print("python produced:", message.value().decode())


producer.produce(os.environ["TOPIC"], key="order-1", value="hello from Python", on_delivery=delivered)
if producer.flush(30) != 0:
    raise SystemExit("not delivered")
```

### Go

With the same client as for reading (`go get github.com/twmb/franz-go/pkg/kgo github.com/twmb/franz-go/pkg/sasl/scram`). It
reports less about itself than the other clients, so the console shows its
producers without their names
([why](troubleshooting/producers-without-telemetry.md)).

```go
package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP")),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}),
		kgo.SASL(scram.Auth{User: os.Getenv("KAFKA_USERNAME"), Pass: os.Getenv("KAFKA_PASSWORD")}.AsSha512Mechanism()),
		// Every in-sync replica has it before it counts as sent; franz-go
		// is idempotent unless told otherwise, so a retry never writes it
		// twice.
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		panic(err)
	}
	defer producer.Close()

	record := &kgo.Record{Topic: os.Getenv("TOPIC"), Key: []byte("order-1"), Value: []byte("hello from Go")}
	if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
		panic(err)
	}
	fmt.Println("go produced:", string(record.Value))
}
```

### Node.js

With the same client as for reading
(`npm install @confluentinc/kafka-javascript`).

```js
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;

async function main() {
  const producer = new Kafka({
    "bootstrap.servers": process.env.KAFKA_BOOTSTRAP,
    "security.protocol": "sasl_ssl",
    "sasl.mechanisms": "SCRAM-SHA-512",
    "sasl.username": process.env.KAFKA_USERNAME,
    "sasl.password": process.env.KAFKA_PASSWORD,
    // Every in-sync replica has it before it counts as sent, and a retry
    // never writes it twice.
    acks: "all",
    "enable.idempotence": true,
    // The partition Java's client picks for a key: every writer of a
    // topic must send a key to the same one, or its order is lost.
    partitioner: "murmur2_random",
  }).producer();
  await producer.connect();
  await producer.send({
    topic: process.env.TOPIC,
    messages: [{ key: "order-1", value: "hello from Node.js" }],
  });
  await producer.disconnect();
  console.log("node produced: hello from Node.js");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
```

## Exactly once: read, process, write

This Java example reads a topic, processes each message, and writes the
result to another topic, exactly once: the output and the input's offsets
commit in one transaction. It takes `TOPIC` to read and `OUTPUT_TOPIC` to
write, besides the connection details.

### Read, process, write in Java

```java
import java.io.FileInputStream;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;

public class ExactlyOnce {
    public static void main(String[] args) throws Exception {
        Properties config = new Properties();
        try (var in = new FileInputStream("client.properties")) {
            config.load(in);
        }
        String input = System.getenv("TOPIC");
        String output = System.getenv("OUTPUT_TOPIC");

        Properties consumerConfig = new Properties();
        consumerConfig.putAll(config);
        consumerConfig.put("group.id", "example-exactly-once");
        consumerConfig.put("auto.offset.reset", "earliest");
        // The offsets commit with the transaction, not on their own.
        consumerConfig.put("enable.auto.commit", "false");
        // Never what an aborted transaction wrote.
        consumerConfig.put("isolation.level", "read_committed");
        consumerConfig.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerConfig.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        Properties producerConfig = new Properties();
        producerConfig.putAll(config);
        // One per instance of the application, the same after a restart, so
        // that a restarted instance fences off its old self.
        producerConfig.put("transactional.id", "example-exactly-once-1");
        producerConfig.put("acks", "all");
        producerConfig.put("enable.idempotence", "true");
        producerConfig.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerConfig.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        try (var consumer = new KafkaConsumer<String, String>(consumerConfig);
                var producer = new KafkaProducer<String, String>(producerConfig)) {
            producer.initTransactions();
            consumer.subscribe(List.of(input));
            for (int i = 0; i < 30; i++) {
                var records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }
                producer.beginTransaction();
                try {
                    var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
                    for (var record : records) {
                        // The processing: here, in capitals.
                        producer.send(new ProducerRecord<>(output, record.key(), record.value().toUpperCase()));
                        offsets.put(new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1));
                    }
                    // The input's offsets commit with the output, or neither does.
                    producer.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
                    producer.commitTransaction();
                } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
                    // Fatal for this producer, such as when a newer instance with
                    // the same transactional.id took over: stop, without aborting.
                    throw e;
                } catch (TimeoutException e) {
                    // Whether it committed is not known: call commitTransaction
                    // again rather than abort, which Kafka refuses now.
                    throw e;
                } catch (KafkaException e) {
                    // Neither the output nor the offsets count.
                    producer.abortTransaction();
                    throw e;
                }
                System.out.println("exactly once: processed " + records.count());
                return;
            }
            throw new IllegalStateException("nothing consumed");
        }
    }
}
```

Consumers of `OUTPUT_TOPIC` read it with `isolation.level=read_committed`.
A real application loops for good rather than returning: after an aborted
transaction it seeks its consumer back to the last committed offsets before
polling again, and after a commit that timed out it calls `commitTransaction`
again.

## If you cannot connect

- **`SaslAuthenticationException` or "invalid credentials":** the user name
  or password is wrong, or the password was rotated. Download
  `client.properties` again.
- **Certificate or hostname errors:** connect by name, not by IP address, and
  do not override the client's trusted certificate authorities.
- **Timeouts:** outbound connections on port 9094 must be allowed from your
  network to the bootstrap address and to every broker name.
