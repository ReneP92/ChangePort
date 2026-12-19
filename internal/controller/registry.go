package controller

import (
	"context"
	"fmt"
	"net/http"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

// SchemaRegistry reads a source's customer's schema registry.
type SchemaRegistry interface {
	// Versions lists a subject's versions, oldest first; none when the
	// registry has no such subject.
	Versions(ctx context.Context, source *v1alpha1.PostgresSource, subject string) ([]int, error)
	// Schema returns a version of a subject.
	Schema(ctx context.Context, source *v1alpha1.PostgresSource, subject string, version int) (schemaregistry.RegisteredSchema, error)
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

// registryURL is the address of the registry in a customer's namespace:
// override's, or its address inside the Kubernetes cluster.
func registryURL(override func(spec provisioning.Spec) string, namespace string) string {
	if override != nil {
		return override(provisioning.Spec{CustomerID: schemaregistry.CustomerID(namespace)})
	}
	return schemaregistry.Address(namespace)
}

// client is the registry's client, by namespace.
func (r *Registry) client() *schemaregistry.Client {
	return &schemaregistry.Client{HTTP: r.HTTP, URL: func(namespace string) string { return registryURL(r.RegistryURL, namespace) }}
}

// Versions implements SchemaRegistry.
func (r *Registry) Versions(ctx context.Context, source *v1alpha1.PostgresSource, subject string) ([]int, error) {
	versions, err := r.client().Versions(ctx, source.Namespace, subject)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", source.Name, err)
	}
	return versions, nil
}

// Schema implements SchemaRegistry.
func (r *Registry) Schema(ctx context.Context, source *v1alpha1.PostgresSource, subject string, version int) (schemaregistry.RegisteredSchema, error) {
	schema, err := r.client().Schema(ctx, source.Namespace, subject, version)
	if err != nil {
		return schema, fmt.Errorf("source %s: %w", source.Name, err)
	}
	return schema, nil
}

// Subjects implements SubjectRules.
func (r *Registry) Subjects(ctx context.Context, namespace string) ([]string, error) {
	return r.client().Subjects(ctx, namespace)
}

// Schemas implements SubjectRules.
func (r *Registry) Schemas(ctx context.Context, namespace, subject string) ([]schemaregistry.RegisteredSchema, error) {
	return r.client().Schemas(ctx, namespace, subject)
}

// HoldFullyCompatible implements SubjectRules.
func (r *Registry) HoldFullyCompatible(ctx context.Context, namespace, subject string) error {
	return r.client().HoldFullyCompatible(ctx, namespace, subject)
}
