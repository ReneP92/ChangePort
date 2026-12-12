package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const saved = "../../internal/cdc/schemachange/testdata/debezium"

func TestTheSameSchemas(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"-before", saved, "-after", saved}, &out, &out); err != nil {
		t.Fatal(err)
	}
	if want := "The upgrade changes nothing in the schemas of the messages.\n"; out.String() != want {
		t.Errorf("output %q, want %q", out.String(), want)
	}
}

func TestSchemasConsumersCannotRead(t *testing.T) {
	after := t.TempDir()
	if err := os.CopyFS(after, os.DirFS(saved)); err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(after, "key.avsc")
	data, err := os.ReadFile(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, bytes.Replace(data, []byte(`"name":"text","type":"string"`), []byte(`"name":"text","type":"bytes"`), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err = run([]string{"-before", saved, "-after", after}, &out, &out)
	if err == nil || !strings.Contains(err.Error(), "Postgres text key columns went from string to bytes (dangerous)") {
		t.Errorf("run: %v, want the key's change", err)
	}
	if !strings.Contains(out.String(), "Postgres text key columns went from string to bytes.") {
		t.Errorf("output %q, want the key's change", out.String())
	}
}

func TestWithoutBothDirectories(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"-before", saved}, &out, &out); err == nil {
		t.Error("run without -after: no error")
	}
}
