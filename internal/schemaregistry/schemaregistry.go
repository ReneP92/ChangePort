// Package schemaregistry reads and sets a customer's Apicurio schema
// registry, through its Confluent-compatible API, inside the Kubernetes
// cluster: for the provisioner's controllers and for the console.
package schemaregistry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ReneP92/changeport/internal/provisioning"
)

// RegisteredSchema is a version of a subject: its schema, and the other
// subjects' versions it refers to by name.
type RegisteredSchema struct {
	// ID is the registry's ID of the schema, which no other subject's
	// version, nor a version of a subject deleted and made anew, has.
	ID int `json:"id"`
	// Version is the version's number in its subject.
	Version    int               `json:"version"`
	Schema     string            `json:"schema"`
	References []SchemaReference `json:"references"`
}

// SchemaReference is a named type a schema takes from another subject.
type SchemaReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// Client calls the registry of a customer, by the customer's namespace.
type Client struct {
	// HTTP calls it; nil uses a client with a 10 second timeout.
	HTTP *http.Client
	// URL locates the registry in a namespace; nil uses its address inside
	// the Kubernetes cluster.
	URL func(namespace string) string
}

// Subjects lists the registry's subjects.
func (c *Client) Subjects(ctx context.Context, namespace string) ([]string, error) {
	var subjects []string
	_, err := c.call(ctx, http.MethodGet, namespace, "list the registry's subjects, %s", "/subjects", nil, &subjects)
	return subjects, err
}

// Versions lists a subject's versions, oldest first; none when the registry
// has no such subject.
func (c *Client) Versions(ctx context.Context, namespace, subject string) ([]int, error) {
	var versions []int
	found, err := c.call(ctx, http.MethodGet, namespace, "read %s from the registry", "/subjects/"+url.PathEscape(subject)+"/versions", nil, &versions)
	if err != nil || !found {
		return nil, err
	}
	return versions, nil
}

// Schema returns a version of a subject.
func (c *Client) Schema(ctx context.Context, namespace, subject string, version int) (RegisteredSchema, error) {
	var schema RegisteredSchema
	path := fmt.Sprintf("/subjects/%s/versions/%d", url.PathEscape(subject), version)
	found, err := c.call(ctx, http.MethodGet, namespace, "read %s from the registry", path, nil, &schema)
	if err == nil && !found {
		err = fmt.Errorf("the registry has no version %d of %s", version, subject)
	}
	return schema, err
}

// Schemas returns a subject's versions, oldest first; none when the registry
// has no such subject.
func (c *Client) Schemas(ctx context.Context, namespace, subject string) ([]RegisteredSchema, error) {
	versions, err := c.Versions(ctx, namespace, subject)
	if err != nil || len(versions) == 0 {
		return nil, err
	}
	schemas := make([]RegisteredSchema, len(versions))
	for i, version := range versions {
		if schemas[i], err = c.Schema(ctx, namespace, subject, version); err != nil {
			return nil, err
		}
	}
	return schemas, nil
}

// HoldFullyCompatible makes every new version of a subject, its first one
// included, readable by and able to read every other, through the Confluent
// API's config of the subject, which Apicurio takes before the subject's
// first version, as its own compatibility rule.
func (c *Client) HoldFullyCompatible(ctx context.Context, namespace, subject string) error {
	var answer map[string]any
	found, err := c.call(ctx, http.MethodPut, namespace, "set the compatibility of %s", "/config/"+url.PathEscape(subject), map[string]string{"compatibility": "FULL_TRANSITIVE"}, &answer)
	if err == nil && !found {
		err = fmt.Errorf("set the compatibility of %s: the registry has no such subject", subject)
	}
	return err
}

// call calls path of the API of the registry in namespace with body, as JSON,
// and reads the answer into into, reporting false when the registry has no
// such thing. What says what the call does, with %s for the path.
func (c *Client) call(ctx context.Context, method, namespace, what, path string, body, into any) (bool, error) {
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return false, err
		}
		payload = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.url(namespace)+"/apis/ccompat/v7"+path, payload)
	if err != nil {
		return false, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return false, fmt.Errorf(what+": %w", path, err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return false, err
	}
	switch {
	case response.StatusCode == http.StatusNotFound:
		return false, nil
	case response.StatusCode != http.StatusOK:
		return false, fmt.Errorf(what+": %s", path, response.Status)
	}
	if err := json.Unmarshal(answer, into); err != nil {
		return false, fmt.Errorf(what+": %w", path, err)
	}
	return true, nil
}

// url is the address of the registry in a namespace.
func (c *Client) url(namespace string) string {
	if c.URL != nil {
		return c.URL(namespace)
	}
	return Address(namespace)
}

// Address is the address of the registry in a namespace, inside the
// Kubernetes cluster.
func Address(namespace string) string {
	return fmt.Sprintf("http://%s.%s.svc:%d", provisioning.Registry, namespace, provisioning.RegistryPort)
}

// CustomerID is the customer of a namespace.
func CustomerID(namespace string) string {
	return strings.TrimPrefix(namespace, provisioning.NamespacePrefix)
}
