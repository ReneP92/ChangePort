package controller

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
	return r.call(ctx, http.MethodGet, source.Namespace, "read %s from the registry of source "+source.Name, path, nil, into)
}

// call calls path of the API of the registry in namespace with body, as JSON,
// and reads the answer into into, reporting false when the registry has no
// such thing. What says what the call does, with %s for the path.
func (r *Registry) call(ctx context.Context, method, namespace, what, path string, body, into any) (bool, error) {
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return false, err
		}
		payload = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, registryURL(r.RegistryURL, namespace)+"/apis/ccompat/v7"+path, payload)
	if err != nil {
		return false, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	httpClient := r.HTTP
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

// Subjects implements SubjectRules.
func (r *Registry) Subjects(ctx context.Context, namespace string) ([]string, error) {
	var subjects []string
	_, err := r.call(ctx, http.MethodGet, namespace, "list the registry's subjects, %s", "/subjects", nil, &subjects)
	return subjects, err
}

// Schemas implements SubjectRules.
func (r *Registry) Schemas(ctx context.Context, namespace, subject string) ([]RegisteredSchema, error) {
	var versions []int
	found, err := r.call(ctx, http.MethodGet, namespace, "read %s from the registry", "/subjects/"+url.PathEscape(subject)+"/versions", nil, &versions)
	if err != nil || !found {
		return nil, err
	}
	schemas := make([]RegisteredSchema, len(versions))
	for i, version := range versions {
		path := fmt.Sprintf("/subjects/%s/versions/%d", url.PathEscape(subject), version)
		found, err := r.call(ctx, http.MethodGet, namespace, "read %s from the registry", path, nil, &schemas[i])
		if err == nil && !found {
			err = fmt.Errorf("the registry has no version %d of %s", version, subject)
		}
		if err != nil {
			return nil, err
		}
	}
	return schemas, nil
}

// HoldFullyCompatible implements SubjectRules, through the Confluent API's
// config of the subject, which Apicurio takes before the subject's first
// version, as its own compatibility rule.
func (r *Registry) HoldFullyCompatible(ctx context.Context, namespace, subject string) error {
	var answer map[string]any
	found, err := r.call(ctx, http.MethodPut, namespace, "set the compatibility of %s", "/config/"+url.PathEscape(subject), map[string]string{"compatibility": "FULL_TRANSITIVE"}, &answer)
	if err == nil && !found {
		err = fmt.Errorf("set the compatibility of %s: the registry has no such subject", subject)
	}
	return err
}

// registryURL is the address of the registry in a customer's namespace:
// override's, or its address inside the Kubernetes cluster.
func registryURL(override func(spec provisioning.Spec) string, namespace string) string {
	spec := provisioning.Spec{CustomerID: strings.TrimPrefix(namespace, provisioning.NamespacePrefix)}
	if override != nil {
		return override(spec)
	}
	return fmt.Sprintf("http://%s.%s.svc:%d", provisioning.Registry, namespace, provisioning.RegistryPort)
}
