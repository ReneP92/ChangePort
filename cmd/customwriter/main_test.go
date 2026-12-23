package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
)

// The registry gives each subject's schema an ID, as the gateway does.
func testWriter(t *testing.T) *writer {
	t.Helper()
	ids := map[string]uint32{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Schema string }
		if user, _, _ := r.BasicAuth(); user != "source-shop" || json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		key := r.URL.Path + body.Schema
		if ids[key] == 0 {
			ids[key] = uint32(len(ids) + 1)
		}
		_ = json.NewEncoder(w).Encode(map[string]uint32{"id": ids[key]})
	}))
	t.Cleanup(server.Close)
	r := newRegistry(server.URL, "source-shop", "secret", nil)
	r.client = server.Client()
	return &writer{registry: r, topic: "orders"}
}

func decoded(t *testing.T, s *schema, wire []byte) (uint32, map[string]any) {
	t.Helper()
	if len(wire) < 5 || wire[0] != 0 {
		t.Fatalf("not Confluent's wire format: %x", wire)
	}
	var value map[string]any
	if err := avro.Unmarshal(s.parsed, wire[5:], &value); err != nil {
		t.Fatal(err)
	}
	return binary.BigEndian.Uint32(wire[1:5]), value
}

func TestTheWritersMessages(t *testing.T) {
	w := testWriter(t)
	record := func(line string) ([]byte, []byte) {
		t.Helper()
		r, err := w.record(t.Context(), strings.Fields(line))
		if err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		return r.Key, r.Value
	}
	key, value := record("upsert 7 120")
	if keyID, k := decoded(t, keySchema, key); keyID != 1 || k["id"] != int64(7) {
		t.Errorf("the key %d %v", keyID, k)
	}
	if valueID, v := decoded(t, valueV1, value); valueID != 2 || v["amount"] != int64(120) {
		t.Errorf("the value %d %v", valueID, v)
	}
	_, value = record("upsert 7 130 hello")
	if valueID, v := decoded(t, valueV2, value); valueID != 3 || v["note"] != "hello" {
		t.Errorf("the second version's value %d %v", valueID, v)
	}
	if key, value = record("delete 7"); value != nil || len(key) == 0 {
		t.Errorf("a tombstone has the value %x", value)
	}
	if key, _ = record("raw 7"); !bytes.HasPrefix(key, []byte("not avro")) {
		t.Errorf("the raw message's key %q", key)
	}
	_, value = record("foreign payments 7")
	if valueID, v := decoded(t, paymentValue, value); valueID != 4 || v["reference"] != "from orders" {
		t.Errorf("the other topic's value %d %v", valueID, v)
	}
	for _, bad := range []string{"upsert x 1", "upsert 1", "move 1", "foreign payments"} {
		if _, err := w.record(t.Context(), strings.Fields(bad)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
	w.topic, w.payments = "payments", true
	_, value = record("upsert 7 300")
	if valueID, v := decoded(t, paymentValue, value); valueID != 4 || v["amount"] != int64(300) {
		t.Errorf("a payment %d %v", valueID, v)
	}
	if _, err := w.record(t.Context(), strings.Fields("upsert 7 300 note")); err == nil {
		t.Error("a payment with a note: no error")
	}
}
