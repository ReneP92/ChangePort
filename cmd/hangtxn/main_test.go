package main

import (
	"hash/crc32"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// The batch is what a transactional producer writes: brokers check its
// length and CRC, and read its records, which a compacted topic, as Kafka
// Connect's offsets topic is, takes only with a key.
func TestTransactionalBatch(t *testing.T) {
	at := time.Date(2026, 12, 14, 4, 40, 0, 0, time.UTC)
	raw := transactionalBatch(50007, 3, []byte("hang"), at)
	var batch kmsg.RecordBatch
	if err := batch.ReadFrom(raw); err != nil {
		t.Fatal(err)
	}
	if int(batch.Length) != len(raw)-12 {
		t.Errorf("Length = %d, want %d", batch.Length, len(raw)-12)
	}
	if want := int32(crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli))); batch.CRC != want {
		t.Errorf("CRC = %d, want %d", batch.CRC, want)
	}
	if batch.Magic != 2 || batch.Attributes&0x10 == 0 || batch.Attributes&0x20 != 0 || batch.ProducerID != 50007 || batch.ProducerEpoch != 3 ||
		batch.FirstSequence != 0 || batch.NumRecords != 1 || batch.FirstTimestamp != at.UnixMilli() {
		t.Errorf("batch = %+v, want one transactional record of producer 50007, epoch 3, from sequence 0", batch)
	}
	var record kmsg.Record
	if err := record.ReadFrom(batch.Records); err != nil {
		t.Fatal(err)
	}
	if string(record.Value) != "hang" || string(record.Key) != "hang" || int(record.Length) != len(batch.Records)-1 {
		t.Errorf("record = %+v, want the key and value hang", record)
	}
}

func TestRunNeedsItsFlags(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-bootstrap", "demo.kafka.changeport.test:9094", "-ca", "ca.crt", "-user", "u", "-password", "p", "-topic", "t"},
		{"-bootstrap", "demo.kafka.changeport.test:9094", "-ca", "ca.crt", "-user", "u", "-password", "p", "-transactional-id", "x"},
	} {
		if err := run(t.Context(), args); err == nil {
			t.Errorf("run(%q) succeeded", args)
		}
	}
}
