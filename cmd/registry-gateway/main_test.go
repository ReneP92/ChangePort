package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/ReneP92/changeport/internal/registrygateway"
)

func TestParseCustomSource(t *testing.T) {
	got, err := parseCustomSource("shop-app:source-shop-app:/etc/changeport/custom-sources/shop-app/password:orders,payments")
	want := registrygateway.CustomSource{
		Name: "shop-app", User: "source-shop-app", PasswordFile: "/etc/changeport/custom-sources/shop-app/password", Topics: []string{"orders", "payments"},
	}
	if err != nil || got.Name != want.Name || got.User != want.User || got.PasswordFile != want.PasswordFile || !slices.Equal(got.Topics, want.Topics) {
		t.Errorf("parseCustomSource() = %+v, %v; want %+v", got, err, want)
	}
	// A source whose topics all fall under a Postgres source's prefix
	// writes none, but its user still reads.
	if got, err := parseCustomSource("shop-app:source-shop-app:/p:"); err != nil || len(got.Topics) != 0 {
		t.Errorf("parseCustomSource() without topics = %+v, %v", got, err)
	}
	for _, bad := range []string{"", "shop-app", "shop-app:source-shop-app:/p", ":source-shop-app:/p:orders", "shop-app::/p:orders", "shop-app:source-shop-app::orders", "shop-app:u:/p:orders,,payments"} {
		if _, err := parseCustomSource(bad); err == nil {
			t.Errorf("parseCustomSource(%q) succeeded", bad)
		}
	}
}

// Once asked to stop, the gateway says it is not ready, so that the load
// balancer stops sending it connections, while it still serves them.
func TestHealthAfterStopping(t *testing.T) {
	stopping := make(chan struct{})
	handler := healthHandler(stopping)
	for _, c := range []struct {
		path    string
		stopped bool
		status  int
	}{
		{"/healthz", false, http.StatusOK},
		{"/readyz", false, http.StatusOK},
		{"/other", false, http.StatusNotFound},
		{"/healthz", true, http.StatusOK},
		{"/readyz", true, http.StatusServiceUnavailable},
	} {
		if c.stopped {
			select {
			case <-stopping:
			default:
				close(stopping)
			}
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, c.path, http.NoBody))
		if recorder.Code != c.status {
			t.Errorf("GET %s, stopping %t = %d, want %d", c.path, c.stopped, recorder.Code, c.status)
		}
	}
}

// Once stopping, the gateway answers with Connection: close, so that clients
// open their next connection where the load balancer sends it, not on one
// the gateway is about to close.
func TestStopServingClosesConnections(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	server.Start()
	defer server.Close()
	stopping := make(chan struct{})
	closes := func() bool {
		t.Helper()
		response, err := server.Client().Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		return response.Close
	}
	if closes() {
		t.Fatal("the server closes connections before stopping")
	}
	stopServing(stopping, server.Config)
	if !closes() {
		t.Error("the server keeps connections open once stopping")
	}
	select {
	case <-stopping:
	default:
		t.Error("stopping is not closed")
	}
}
