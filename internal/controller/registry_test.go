package controller

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

func TestRegistry(t *testing.T) {
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.EscapedPath())
		switch r.URL.EscapedPath() {
		case "/apis/ccompat/v7/subjects/app.public.orders-value/versions":
			_, _ = w.Write([]byte(`[1,2]`))
		case "/apis/ccompat/v7/subjects/app.Sales.Order_Lines-value/versions":
			http.Error(w, `{"error_code":40401,"message":"Subject not found"}`, http.StatusNotFound)
		case "/apis/ccompat/v7/subjects/app.public.orders-value/versions/2":
			_, _ = w.Write([]byte(`{"subject":"app.public.orders-value","version":2,"id":7,"schema":"{}",` +
				`"references":[{"name":"app.public.orders.Value","subject":"app.public.orders.Value","version":2}]}`))
		default:
			http.Error(w, "broken", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	registry := &Registry{RegistryURL: func(spec provisioning.Spec) string {
		if spec.CustomerID != "acme" {
			t.Errorf("customer = %q", spec.CustomerID)
		}
		return server.URL
	}}
	const namespace = "customer-acme"

	versions, err := registry.Versions(t.Context(), namespace, "app.public.orders-value")
	if err != nil || !slices.Equal(versions, []int{1, 2}) {
		t.Errorf("Versions = %v, %v", versions, err)
	}
	if versions, err := registry.Versions(t.Context(), namespace, "app.Sales.Order_Lines-value"); err != nil || versions != nil {
		t.Errorf("Versions of a subject the registry lacks = %v, %v; want none", versions, err)
	}
	schema, err := registry.Schema(t.Context(), namespace, "app.public.orders-value", 2)
	if err != nil || schema.Schema != "{}" || len(schema.References) != 1 ||
		schema.References[0] != (schemaregistry.SchemaReference{Name: "app.public.orders.Value", Subject: "app.public.orders.Value", Version: 2}) {
		t.Errorf("Schema = %+v, %v", schema, err)
	}
	if _, err := registry.Schema(t.Context(), namespace, "app.public.orders-value", 3); err == nil || !strings.Contains(err.Error(), "500") {
		t.Errorf("Schema of a version the registry fails on = %v", err)
	}
	if _, err := registry.Versions(t.Context(), namespace, "a/b"); err == nil {
		t.Error("Versions of a subject the registry fails on succeeded")
	}
	if !slices.Contains(paths, "/apis/ccompat/v7/subjects/a%2Fb/versions") {
		t.Errorf("paths = %q, want the subject escaped", paths)
	}
}

func TestRegistryRules(t *testing.T) {
	var held []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch path := r.URL.EscapedPath(); {
		case path == "/apis/ccompat/v7/subjects":
			_, _ = w.Write([]byte(`["orders-value","orders-key"]`))
		case path == "/apis/ccompat/v7/subjects/orders-value/versions":
			_, _ = w.Write([]byte(`[1,3]`))
		case strings.HasPrefix(path, "/apis/ccompat/v7/subjects/orders-value/versions/"):
			version := strings.TrimPrefix(path, "/apis/ccompat/v7/subjects/orders-value/versions/")
			_, _ = w.Write([]byte(`{"subject":"orders-value","version":` + version + `,"id":` + version + `0,"schema":"\"long\""}`))
		case r.Method == http.MethodPut && path == "/apis/ccompat/v7/config/orders-value":
			body, _ := io.ReadAll(r.Body)
			held = append(held, r.Header.Get("Content-Type")+" "+string(body))
			_, _ = w.Write([]byte(`{"compatibility":"FULL_TRANSITIVE"}`))
		default:
			http.Error(w, `{"error_code":40401,"message":"Subject not found"}`, http.StatusNotFound)
		}
	}))
	defer server.Close()
	registry := &Registry{RegistryURL: func(provisioning.Spec) string { return server.URL }}

	if subjects, err := registry.Subjects(t.Context(), "customer-acme"); err != nil || !slices.Equal(subjects, []string{"orders-value", "orders-key"}) {
		t.Errorf("Subjects = %v, %v", subjects, err)
	}
	schemas, err := registry.Schemas(t.Context(), "customer-acme", "orders-value")
	if err != nil || len(schemas) != 2 || schemas[1].Version != 3 || schemas[1].ID != 30 || schemas[1].Schema != `"long"` {
		t.Errorf("Schemas = %+v, %v", schemas, err)
	}
	if schemas, err := registry.Schemas(t.Context(), "customer-acme", "payments-value"); err != nil || schemas != nil {
		t.Errorf("Schemas of a subject the registry lacks = %v, %v; want none", schemas, err)
	}
	if err := registry.HoldFullyCompatible(t.Context(), "customer-acme", "orders-value"); err != nil ||
		!slices.Equal(held, []string{`application/vnd.schemaregistry.v1+json {"compatibility":"FULL_TRANSITIVE"}`}) {
		t.Errorf("HoldFullyCompatible = %v, sent %q", err, held)
	}
	// A registry that won't keep the rule must not let the topic join.
	if err := registry.HoldFullyCompatible(t.Context(), "customer-acme", "payments-value"); err == nil {
		t.Error("HoldFullyCompatible succeeded on a registry that answered 404")
	}
}
