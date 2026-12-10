package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// SchemaRegistry reads a source's customer's schema registry.
type SchemaRegistry interface {
	// Versions lists a subject's versions, oldest first; none when the
	// registry has no such subject.
	Versions(ctx context.Context, source *v1alpha1.PostgresSource, subject string) ([]int, error)
	// Schema returns a version of a subject.
	Schema(ctx context.Context, source *v1alpha1.PostgresSource, subject string, version int) (RegisteredSchema, error)
}

// RegisteredSchema is a version of a subject: its schema, and the other
// subjects' versions it refers to by name.
type RegisteredSchema struct {
	// ID is the registry's ID of the schema, which no other subject's
	// version, nor a version of a subject deleted and made anew, has.
	ID         int               `json:"id"`
	Schema     string            `json:"schema"`
	References []SchemaReference `json:"references"`
}

// SchemaReference is a named type a schema takes from another subject.
type SchemaReference struct {
	Name    string `json:"name"`
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// Registry is the SchemaRegistry of the customer's Apicurio registry,
// through its Confluent-compatible API, inside the Kubernetes cluster.
type Registry struct {
	// HTTP reads it; nil uses a client with a 10 second timeout.
	HTTP *http.Client
	// RegistryURL locates a customer's registry; nil uses its address
	// inside the Kubernetes cluster.
	RegistryURL func(spec provisioning.Spec) string
}

var _ SchemaRegistry = (*Registry)(nil)

// Versions implements SchemaRegistry.
func (r *Registry) Versions(ctx context.Context, source *v1alpha1.PostgresSource, subject string) ([]int, error) {
	var versions []int
	found, err := r.get(ctx, source, "/subjects/"+url.PathEscape(subject)+"/versions", &versions)
	if err != nil || !found {
		return nil, err
	}
	return versions, nil
}

// Schema implements SchemaRegistry.
func (r *Registry) Schema(ctx context.Context, source *v1alpha1.PostgresSource, subject string, version int) (RegisteredSchema, error) {
	var schema RegisteredSchema
	found, err := r.get(ctx, source, fmt.Sprintf("/subjects/%s/versions/%d", url.PathEscape(subject), version), &schema)
	if err == nil && !found {
		err = fmt.Errorf("the registry of source %s has no version %d of %s", source.Name, version, subject)
	}
	return schema, err
}

// get reads path of the registry's API into into, and reports false when the
// registry has no such thing.
func (r *Registry) get(ctx context.Context, source *v1alpha1.PostgresSource, path string, into any) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, registryURL(r.RegistryURL, source)+"/apis/ccompat/v7"+path, nil)
	if err != nil {
		return false, err
	}
	httpClient := r.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return false, fmt.Errorf("read %s from the registry of source %s: %w", path, source.Name, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		return false, err
	}
	switch {
	case response.StatusCode == http.StatusNotFound:
		return false, nil
	case response.StatusCode != http.StatusOK:
		return false, fmt.Errorf("read %s from the registry of source %s: %s", path, source.Name, response.Status)
	}
	if err := json.Unmarshal(body, into); err != nil {
		return false, fmt.Errorf("read %s from the registry of source %s: %w", path, source.Name, err)
	}
	return true, nil
}

// registryURL is the address of a source's customer's registry: override's,
// or its address inside the Kubernetes cluster.
func registryURL(override func(spec provisioning.Spec) string, source *v1alpha1.PostgresSource) string {
	spec := provisioning.Spec{CustomerID: strings.TrimPrefix(source.Namespace, provisioning.NamespacePrefix)}
	if override != nil {
		return override(spec)
	}
	return fmt.Sprintf("http://%s.%s.svc:%d", provisioning.Registry, source.Namespace, provisioning.RegistryPort)
}
