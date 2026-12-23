package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/hamba/avro/v2"
)

// schema is an Avro schema, as registered and as it encodes.
type schema struct {
	text   string
	parsed avro.Schema
}

func mustSchema(text string) *schema {
	return &schema{text: text, parsed: avro.MustParse(text)}
}

func (s *schema) encode(value map[string]any) ([]byte, error) { return avro.Marshal(s.parsed, value) }

// The topic's key, an order's two versions, the second adding a note
// older writers lack, and a payment, the value of the other topic.
var (
	keySchema = mustSchema(`{"type":"record","name":"OrderKey","namespace":"test.changeport","fields":[{"name":"id","type":"long"}]}`)
	valueV1   = mustSchema(`{"type":"record","name":"Order","namespace":"test.changeport","fields":[` +
		`{"name":"id","type":"long"},{"name":"amount","type":"long"}]}`)
	valueV2 = mustSchema(`{"type":"record","name":"Order","namespace":"test.changeport","fields":[` +
		`{"name":"id","type":"long"},{"name":"amount","type":"long"},{"name":"note","type":"string","default":"none yet"}]}`)
	paymentValue = mustSchema(`{"type":"record","name":"Payment","namespace":"test.changeport","fields":[` +
		`{"name":"id","type":"long"},{"name":"amount","type":"long"},{"name":"reference","type":"string","default":""}]}`)
)

// registry registers schemas through the registry gateway, as a
// serializer does, each once.
type registry struct {
	url, user, password string
	client              *http.Client
	ids                 map[[2]string]uint32
}

func newRegistry(base, user, password string, tlsConfig *tls.Config) *registry {
	return &registry{
		url: base, user: user, password: password,
		client: &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsConfig}},
		ids:    map[[2]string]uint32{},
	}
}

// register returns the ID of the subject's version of the schema,
// registering it if the subject has none.
func (r *registry) register(ctx context.Context, subject, text string) (uint32, error) {
	if id, ok := r.ids[[2]string{subject, text}]; ok {
		return id, nil
	}
	body, err := json.Marshal(map[string]string{"schema": text})
	if err != nil {
		return 0, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url+"/subjects/"+url.PathEscape(subject)+"/versions", bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	request.SetBasicAuth(r.user, r.password)
	request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	response, err := r.client.Do(request)
	if err != nil {
		return 0, fmt.Errorf("register %s: %w", subject, err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, err
	}
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("register %s: %s: %s", subject, response.Status, answer)
	}
	var registered struct {
		ID uint32 `json:"id"`
	}
	if err := json.Unmarshal(answer, &registered); err != nil {
		return 0, fmt.Errorf("register %s: %w", subject, err)
	}
	r.ids[[2]string{subject, text}] = registered.ID
	return registered.ID, nil
}
