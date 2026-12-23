// Command customwriter writes a topic of a custom source on kind, for
// hack/snowflake-custom-sink-test.sh, as a custom source's program does
// (docs/custom-sources.md): keyed Avro messages in Confluent's wire format,
// their schemas registered through the registry gateway, each key in the
// partition Java's clients hash it to. It also writes the messages a
// program should not, which stop a destination's table: one whose key is
// not Avro, and one of another topic's value schema.
//
// It reads one command a line from stdin, and prints the partition and
// offset of each message it writes, or a bulk's count:
//
//	upsert <id> <amount>         an order, or with -value payment a payment
//	upsert <id> <amount> <note>  an order of the second version, which adds the note
//	delete <id>                  a tombstone
//	raw <id>                     a message whose key is not Avro
//	foreign <topic> <id>         a payment, of the other topic's value schema
//	bulk <from> <to> <amount>    an order of each ID from one to the other, at once
//
// It runs as a SCRAM user, in a container on the Docker host's network,
// which reaches the brokers' and the gateway's load balancers.
//
// Usage: customwriter -bootstrap demo.kafka.changeport.test:9094 -ca ca.crt -user u -password p \
//
//	-registry https://registry.demo.kafka.changeport.test -topic orders [-value payment] < commands
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout)
	cancel()
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("customwriter", flag.ContinueOnError)
	bootstrap := fs.String("bootstrap", "", "the cluster's bootstrap address")
	caFile := fs.String("ca", "", "the PEM file of the CA of the cluster's listener and the gateway")
	user := fs.String("user", "", "the SCRAM-SHA-512 user")
	password := fs.String("password", "", "its password")
	registryURL := fs.String("registry", "", "the registry gateway's URL")
	topic := fs.String("topic", "", "the topic to write")
	value := fs.String("value", "order", "the topic's values: order or payment")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *bootstrap == "" || *caFile == "" || *user == "" || *password == "" || *registryURL == "" || *topic == "" {
		return errors.New("-bootstrap, -ca, -user, -password, -registry and -topic are required")
	}
	if *value != "order" && *value != "payment" {
		return errors.New("-value is order or payment")
	}
	ca, err := os.ReadFile(*caFile)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return fmt.Errorf("%s holds no certificate", *caFile)
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(*bootstrap),
		kgo.DialTLSConfig(tlsConfig),
		kgo.SASL(scram.Auth{User: *user, Pass: *password}.AsSha512Mechanism()),
		kgo.DefaultProduceTopic(*topic),
		// Java's clients' partitioner: murmur2 of the key.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return err
	}
	defer kafka.Close()
	w := &writer{
		kafka:    kafka,
		registry: newRegistry(*registryURL, *user, *password, tlsConfig),
		topic:    *topic,
		payments: *value == "payment",
	}
	lines := bufio.NewScanner(in)
	for lines.Scan() {
		line := strings.TrimSpace(lines.Text())
		if line == "" {
			continue
		}
		command := strings.Fields(line)
		if command[0] == "bulk" {
			written, err := w.bulk(ctx, command[1:])
			if err != nil {
				return fmt.Errorf("%q: %w", line, err)
			}
			if _, err := fmt.Fprintf(out, "%d\n", written); err != nil {
				return err
			}
			continue
		}
		record, err := w.record(ctx, command)
		if err != nil {
			return fmt.Errorf("%q: %w", line, err)
		}
		produced, err := kafka.ProduceSync(ctx, record).First()
		if err != nil {
			return fmt.Errorf("%q: write: %w", line, err)
		}
		if _, err := fmt.Fprintf(out, "%d %d\n", produced.Partition, produced.Offset); err != nil {
			return err
		}
	}
	return lines.Err()
}

// writer makes the topic's messages, registering each schema it first
// uses.
type writer struct {
	kafka    *kgo.Client
	registry *registry
	topic    string
	// payments is whether the topic's values are payments, not orders.
	payments bool
}

func (w *writer) record(ctx context.Context, command []string) (*kgo.Record, error) {
	if len(command) < 2 {
		return nil, errors.New("want a command and an ID")
	}
	verb, args := command[0], command[1:]
	if verb == "foreign" {
		if len(args) != 2 {
			return nil, errors.New("want foreign <topic> <id>")
		}
		verb, args = "foreign", args[1:]
	}
	id, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("the ID: %w", err)
	}
	key, err := w.encode(ctx, w.topic+"-key", keySchema, map[string]any{"id": id})
	if err != nil {
		return nil, err
	}
	switch {
	case verb == "delete" && len(args) == 1:
		return &kgo.Record{Key: key}, nil
	case verb == "raw" && len(args) == 1:
		return &kgo.Record{Key: []byte("not avro " + args[0]), Value: []byte("not avro either")}, nil
	case verb == "foreign" && len(args) == 1:
		other := command[1]
		value, err := w.encode(ctx, other+"-value", paymentValue, map[string]any{"id": id, "amount": int64(0), "reference": "from " + w.topic})
		return &kgo.Record{Key: key, Value: value}, err
	case verb == "upsert" && (len(args) == 2 || len(args) == 3):
		amount, err := strconv.ParseInt(args[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("the amount: %w", err)
		}
		schema, fields := valueV1, map[string]any{"id": id, "amount": amount}
		switch {
		case w.payments && len(args) == 3:
			return nil, errors.New("a payment has no note")
		case w.payments:
			schema, fields["reference"] = paymentValue, ""
		case len(args) == 3:
			schema, fields["note"] = valueV2, args[2]
		}
		value, err := w.encode(ctx, w.topic+"-value", schema, fields)
		return &kgo.Record{Key: key, Value: value}, err
	}
	return nil, fmt.Errorf("unknown command %s with %d arguments", verb, len(args))
}

// bulk writes an order of each ID in a range, all in flight at once, and
// returns how many it wrote once all are.
func (w *writer) bulk(ctx context.Context, args []string) (int, error) {
	if len(args) != 3 {
		return 0, errors.New("want bulk <from> <to> <amount>")
	}
	var bounds [3]int64
	for i, arg := range args {
		n, err := strconv.ParseInt(arg, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%s: %w", arg, err)
		}
		bounds[i] = n
	}
	if bounds[0] > bounds[1] {
		return 0, errors.New("from is after to")
	}
	var mu sync.Mutex
	var failed error
	var wg sync.WaitGroup
	for id := bounds[0]; id <= bounds[1]; id++ {
		record, err := w.record(ctx, []string{"upsert", strconv.FormatInt(id, 10), args[2]})
		if err != nil {
			return 0, err
		}
		wg.Add(1)
		w.kafka.Produce(ctx, record, func(_ *kgo.Record, err error) {
			defer wg.Done()
			if err != nil {
				mu.Lock()
				failed = errors.Join(failed, err)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if failed != nil {
		return 0, fmt.Errorf("write: %w", failed)
	}
	return int(bounds[1] - bounds[0] + 1), nil
}

// encode is a value of a subject's schema in Confluent's wire format: a
// zero, the schema's ID, then the value in Avro's binary encoding.
func (w *writer) encode(ctx context.Context, subject string, schema *schema, value map[string]any) ([]byte, error) {
	id, err := w.registry.register(ctx, subject, schema.text)
	if err != nil {
		return nil, err
	}
	encoded, err := schema.encode(value)
	if err != nil {
		return nil, err
	}
	header := make([]byte, 5)
	binary.BigEndian.PutUint32(header[1:], id)
	return append(header, encoded...), nil
}
