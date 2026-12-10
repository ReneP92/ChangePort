package controller

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/provisioning"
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
	source := newSource()

	versions, err := registry.Versions(t.Context(), source, "app.public.orders-value")
	if err != nil || !slices.Equal(versions, []int{1, 2}) {
		t.Errorf("Versions = %v, %v", versions, err)
	}
	if versions, err := registry.Versions(t.Context(), source, "app.Sales.Order_Lines-value"); err != nil || versions != nil {
		t.Errorf("Versions of a subject the registry lacks = %v, %v; want none", versions, err)
	}
	schema, err := registry.Schema(t.Context(), source, "app.public.orders-value", 2)
	if err != nil || schema.Schema != "{}" || len(schema.References) != 1 ||
		schema.References[0] != (SchemaReference{Name: "app.public.orders.Value", Subject: "app.public.orders.Value", Version: 2}) {
		t.Errorf("Schema = %+v, %v", schema, err)
	}
	if _, err := registry.Schema(t.Context(), source, "app.public.orders-value", 3); err == nil || !strings.Contains(err.Error(), "500") {
		t.Errorf("Schema of a version the registry fails on = %v", err)
	}
	if _, err := registry.Versions(t.Context(), source, "a/b"); err == nil {
		t.Error("Versions of a subject the registry fails on succeeded")
	}
	if !slices.Contains(paths, "/apis/ccompat/v7/subjects/a%2Fb/versions") {
		t.Errorf("paths = %q, want the subject escaped", paths)
	}
}
