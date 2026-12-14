// Command hangtxn leaves a hanging transaction on a partition of a
// customer's cluster on kind, for hack/hanging-transaction-test.sh: a
// transaction open on the partition that its coordinator never hears of, as
// a broker that loses a transaction's marker leaves one (docs/cdc.md,
// Hanging transactions). It initializes a transactional producer, turns off
// the brokers' check that a transactional write's partition is in its
// transaction for the moment of one write, and writes the partition one
// transactional record with a produce request of transaction version 1,
// which never adds the partition to the transaction. Kafka never ends that
// transaction by itself.
//
// It runs as a SCRAM user that may initialize the transactional ID, write
// the topic, and alter the brokers' configuration, in a container on the
// Docker host's network, which reaches the brokers' load balancers.
//
// Usage: hangtxn -bootstrap demo.kafka.changeport.test:9094 -ca ca.crt -user u -password p \
//
//	-topic changeport.cdc.heartbeat.app -transactional-id changeport.connect-hang-0
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	err := run(ctx, os.Args[1:])
	cancel()
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(1)
	}
}

// verificationConfig is the brokers' check that a transactional write's
// partition is in its transaction, which a produce request of transaction
// version 1 needs to skip it.
const verificationConfig = "transaction.partition.verification.enable"

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("hangtxn", flag.ContinueOnError)
	bootstrap := fs.String("bootstrap", "", "the cluster's bootstrap address")
	caFile := fs.String("ca", "", "the PEM file of the CA of the cluster's listener")
	user := fs.String("user", "", "the SCRAM-SHA-512 user")
	password := fs.String("password", "", "its password")
	topic := fs.String("topic", "", "the topic whose partition 0 gets the transaction")
	transactionalID := fs.String("transactional-id", "", "the producer's transactional ID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *bootstrap == "" || *caFile == "" || *user == "" || *password == "" || *topic == "" || *transactionalID == "" {
		return errors.New("-bootstrap, -ca, -user, -password, -topic and -transactional-id are required")
	}
	ca, err := os.ReadFile(*caFile)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return fmt.Errorf("%s holds no certificate", *caFile)
	}
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(*bootstrap),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}),
		kgo.SASL(scram.Auth{User: *user, Pass: *password}.AsSha512Mechanism()),
		// Produce requests of Kafka 4 are of transaction version 2, with
		// which the broker adds the partition to the transaction itself.
		kgo.MaxVersions(kversion.V3_9_0()),
	)
	if err != nil {
		return err
	}
	defer kafka.Close()
	admin := kadm.NewClient(kafka)

	initialize := kmsg.NewPtrInitProducerIDRequest()
	initialize.TransactionalID = transactionalID
	initialize.TransactionTimeoutMillis = 10_000
	initialized, err := initialize.RequestWith(ctx, kafka)
	if err == nil {
		err = kerr.ErrorForCode(initialized.ErrorCode)
	}
	if err != nil {
		return fmt.Errorf("initialize producer %s: %w", *transactionalID, err)
	}

	written, err := unverified(ctx, admin, func() (int64, error) {
		return write(ctx, kafka, admin, *topic, *transactionalID, initialized.ProducerID, initialized.ProducerEpoch)
	})
	if err != nil {
		return err
	}
	fmt.Printf("producer %d of %s has a transaction open on partition 0 of %s from offset %d\n", initialized.ProducerID, *transactionalID, *topic, written)
	return nil
}

// unverified runs write while the brokers do not verify transactional
// writes, and gives them back their default whatever happens, so that the
// cluster's later tests write as clients do.
func unverified(ctx context.Context, admin *kadm.Client, write func() (int64, error)) (int64, error) {
	off := "false"
	restore := func() error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		return setVerification(ctx, admin, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: verificationConfig}, "true")
	}
	if err := setVerification(ctx, admin, kadm.AlterConfig{Name: verificationConfig, Value: &off}, off); err != nil {
		return 0, errors.Join(err, restore())
	}
	written, err := write()
	return written, errors.Join(err, restore())
}

// setVerification alters the brokers' verification of transactional
// writes, and waits for each broker to apply it, which they do as it
// reaches them through the metadata log.
func setVerification(ctx context.Context, admin *kadm.Client, alter kadm.AlterConfig, want string) error {
	altered, err := admin.AlterBrokerConfigs(ctx, []kadm.AlterConfig{alter})
	for _, a := range altered {
		err = errors.Join(err, a.Err)
	}
	if err != nil {
		return fmt.Errorf("set %s to %s: %w", verificationConfig, want, err)
	}
	brokers, err := admin.ListBrokers(ctx)
	if err != nil {
		return err
	}
	for range 60 {
		configs, err := admin.DescribeBrokerConfigs(ctx, brokers.NodeIDs()...)
		if err != nil {
			return err
		}
		applied := true
		for _, broker := range configs {
			for _, config := range broker.Configs {
				applied = applied && (config.Key != verificationConfig || config.MaybeValue() == want)
			}
		}
		if applied {
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("the brokers do not apply %s=%s", verificationConfig, want)
}

// write writes one transactional record to partition 0 of topic, at its
// leader, and returns its offset.
func write(ctx context.Context, kafka *kgo.Client, admin *kadm.Client, topic, transactionalID string, producerID int64, epoch int16) (int64, error) {
	metadata, err := admin.Metadata(ctx, topic)
	if err != nil {
		return 0, err
	}
	partition, ok := metadata.Topics[topic].Partitions[0]
	if !ok {
		return 0, fmt.Errorf("topic %s has no partition 0", topic)
	}
	produce := kmsg.NewPtrProduceRequest()
	produce.TransactionID = &transactionalID
	produce.Acks = -1
	produce.TimeoutMillis = 10_000
	requestTopic := kmsg.NewProduceRequestTopic()
	requestTopic.Topic = topic
	requestPartition := kmsg.NewProduceRequestTopicPartition()
	requestPartition.Partition = 0
	requestPartition.Records = transactionalBatch(producerID, epoch, []byte("hang"), time.Now())
	requestTopic.Partitions = append(requestTopic.Partitions, requestPartition)
	produce.Topics = append(produce.Topics, requestTopic)
	produced, err := produce.RequestWith(ctx, kafka.Broker(int(partition.Leader)))
	if err != nil {
		return 0, fmt.Errorf("write to %s: %w", topic, err)
	}
	if len(produced.Topics) != 1 || len(produced.Topics[0].Partitions) != 1 {
		return 0, fmt.Errorf("the leader of %s did not answer for partition 0", topic)
	}
	written := produced.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(written.ErrorCode); err != nil {
		return 0, fmt.Errorf("write to partition 0 of %s: %w", topic, err)
	}
	return written.BaseOffset, nil
}

// transactionalBatch is a record batch of one transactional record of a
// producer's first sequence, keyed by its value, as compacted topics take
// only records with a key. Kafka Connect never reads it: read_committed, it
// skips it once aborted.
func transactionalBatch(producerID int64, epoch int16, value []byte, at time.Time) []byte {
	record := kmsg.NewRecord()
	record.Key, record.Value = value, value
	// Length counts what follows its own varint, which is one byte while it
	// is 0.
	record.Length = int32(len(record.AppendTo(nil)) - 1) //nolint:gosec // G115: a record of a few bytes

	batch := kmsg.NewRecordBatch()
	batch.Magic = 2
	batch.Attributes = 0x10 // transactional
	batch.FirstTimestamp, batch.MaxTimestamp = at.UnixMilli(), at.UnixMilli()
	batch.ProducerID, batch.ProducerEpoch = producerID, epoch
	batch.NumRecords = 1
	batch.Records = record.AppendTo(nil)
	raw := batch.AppendTo(nil)
	// Length counts from the partition leader epoch on, after the first
	// offset and itself; the CRC covers from the attributes on.
	batch.Length = int32(len(raw) - 12) //nolint:gosec // G115: a batch of a few bytes
	raw = batch.AppendTo(nil)
	batch.CRC = int32(crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli))) //nolint:gosec // G115: the checksum's bits, which Kafka keeps as an int32
	return batch.AppendTo(nil)
}
