package registrygateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// registry is a stand-in for Apicurio's Confluent-compatible API, which
// records the requests it gets.
type registry struct {
	server   *httptest.Server
	requests []string
	headers  []http.Header
	// answers answer requests by method and path under the API, such as
	// "POST /subjects/orders-key", before anything else.
	answers map[string]answer
	// keys hold the versions of the subjects in it as Apicurio does:
	// registering a schema adds a version unless a live one has it, looking
	// one up finds a live version, or with deleted=true a deleted one too,
	// and deleting a version marks it deleted, or with permanent=true
	// removes it. Any other subject has no versions.
	keys map[string][]version
	// ids are the schemas' IDs, which outlive their versions.
	ids map[string]int
	// beforeRegistering runs as the registry gets a registration, as another
	// client's may land just before it.
	beforeRegistering func()
	// beforeDeleting runs as the registry gets a version's deletion, as
	// another client's may land just before it.
	beforeDeleting func(subject string, number int)
}

// answer is the registry's answer to a request.
type answer struct {
	status int
	body   string
}

// version is a version of a subject.
type version struct {
	number  int
	schema  string
	deleted bool
}

// The registry's answers to a lookup, as the spike (CHA-105) found Apicurio's:
// the schema, a subject without versions, and another schema.
var (
	found     = answer{http.StatusOK, `{"subject":"orders-key","version":1,"id":7,"schema":"\"string\""}`}
	noSubject = answer{http.StatusNotFound, `{"error_code":40401,"message":"Subject not found"}`}
)

func newRegistry(t *testing.T) *registry {
	t.Helper()
	r := &registry{answers: map[string]answer{}, keys: map[string][]version{}, ids: map[string]int{}}
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.requests = append(r.requests, req.Method+" "+req.URL.RequestURI()+" "+string(body))
		r.headers = append(r.headers, req.Header.Clone())
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		path := strings.TrimPrefix(req.URL.Path, "/apis/ccompat/v7")
		if a, ok := r.answers[req.Method+" "+path]; ok {
			w.WriteHeader(a.status)
			_, _ = w.Write([]byte(a.body))
			return
		}
		if path == "/subjects" || path == "/subjects/" {
			list := []byte(`["orders-value","app.public.orders-key","app.public.orders-value","changeport.cdc.heartbeat.app-value"]`)
			// Apicurio compresses the list for a client that asks.
			if strings.Contains(req.Header.Get("Accept-Encoding"), "gzip") {
				var compressed bytes.Buffer
				zw := gzip.NewWriter(&compressed)
				_, _ = zw.Write(list)
				_ = zw.Close()
				w.Header().Set("Content-Encoding", "gzip")
				list = compressed.Bytes()
			}
			_, _ = w.Write(list)
			return
		}
		if segments := strings.Split(strings.TrimPrefix(path, "/subjects/"), "/"); strings.HasPrefix(path, "/subjects/") {
			if status, answer, ok := r.versions(req, segments, string(body)); ok {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(answer))
				return
			}
		}
		_, _ = w.Write([]byte(`{"id":7}`))
	}))
	t.Cleanup(r.server.Close)
	return r
}

// versions serves the versions of a subject: its lookup, its registrations,
// its list of versions and deleting one. It reports false for other
// requests.
func (r *registry) versions(req *http.Request, segments []string, body string) (int, string, bool) {
	subject := segments[0]
	var schema struct {
		Schema string `json:"schema"`
	}
	_ = json.Unmarshal([]byte(body), &schema)
	live := func(v version) bool { return !v.deleted || req.URL.Query().Get("deleted") == "true" }
	switch {
	case req.Method == http.MethodPost && len(segments) == 1:
		if len(r.keys[subject]) == 0 {
			return noSubject.status, noSubject.body, true
		}
		for _, v := range r.keys[subject] {
			if live(v) && v.schema == schema.Schema {
				return http.StatusOK, fmt.Sprintf(`{"subject":%q,"version":%d,"id":%d}`, subject, v.number, r.ids[v.schema]), true
			}
		}
		return http.StatusNotFound, `{"error_code":40403,"message":"Schema not found"}`, true
	case req.Method == http.MethodPost && len(segments) == 2 && segments[1] == "versions":
		if r.beforeRegistering != nil {
			r.beforeRegistering()
		}
		return http.StatusOK, fmt.Sprintf(`{"id":%d}`, r.register(subject, schema.Schema)), true
	case req.Method == http.MethodGet && len(segments) == 2 && segments[1] == "versions":
		numbers := []int{}
		for _, v := range r.keys[subject] {
			if live(v) {
				numbers = append(numbers, v.number)
			}
		}
		// A subject without a live version is none.
		if len(numbers) == 0 {
			return noSubject.status, noSubject.body, true
		}
		list, _ := json.Marshal(numbers)
		return http.StatusOK, string(list), true
	case req.Method == http.MethodDelete && len(segments) == 3:
		number, _ := strconv.Atoi(segments[2])
		if r.beforeDeleting != nil {
			r.beforeDeleting(subject, number)
		}
		i := slices.IndexFunc(r.keys[subject], func(v version) bool { return v.number == number })
		permanent := req.URL.Query().Get("permanent") == "true"
		switch {
		case i < 0:
			return http.StatusNotFound, `{"error_code":40402,"message":"Version not found"}`, true
		case permanent && !r.keys[subject][i].deleted:
			return http.StatusNotFound, `{"error_code":40407,"message":"Version not soft deleted"}`, true
		case !permanent && r.keys[subject][i].deleted:
			return http.StatusConflict, `{"error_code":40406,"message":"Schema is already soft deleted"}`, true
		case permanent:
			r.keys[subject] = slices.Delete(r.keys[subject], i, i+1)
		default:
			r.keys[subject][i].deleted = true
		}
		return http.StatusOK, strconv.Itoa(number), true
	}
	return 0, "", false
}

// register registers a schema under a subject, and returns its ID.
func (r *registry) register(subject, schema string) int {
	if _, ok := r.ids[schema]; !ok {
		r.ids[schema] = len(r.ids) + 1
	}
	if !slices.ContainsFunc(r.keys[subject], func(v version) bool { return !v.deleted && v.schema == schema }) {
		number := 1
		if n := len(r.keys[subject]); n > 0 {
			number = r.keys[subject][n-1].number + 1
		}
		r.keys[subject] = append(r.keys[subject], version{number: number, schema: schema})
	}
	return r.ids[schema]
}

type fixture struct {
	gateway  *Gateway
	registry *registry
	// ctx is the requests' context, if not the background.
	ctx      context.Context
	now      time.Time
	password string
	// shopPassword is custom source shop-app's, whose user writes orders
	// and payments.
	shopPassword string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{registry: newRegistry(t), now: time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	passwordFile := filepath.Join(dir, "password")
	f.password = "Kafka-p4ssword"
	if err := os.WriteFile(passwordFile, []byte(f.password), 0o600); err != nil {
		t.Fatal(err)
	}
	f.shopPassword = "sh0p-app-p4ssword"
	if err := os.WriteFile(filepath.Join(dir, "shop-app"), []byte(f.shopPassword+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pos"), []byte("p0s-p4ssword"), 0o600); err != nil {
		t.Fatal(err)
	}
	upstream, _ := url.Parse(f.registry.server.URL + "/apis/ccompat/v7")
	f.gateway = New(Config{
		Upstream: upstream, Username: "admin", PasswordFile: passwordFile,
		Sources: []string{"app", "shop-db"},
		CustomSources: []CustomSource{
			{Name: "shop-app", User: "source-shop-app", PasswordFile: filepath.Join(dir, "shop-app"), Topics: []string{"orders", "payments"}},
			// It writes orders too.
			{Name: "pos", User: "source-pos", PasswordFile: filepath.Join(dir, "pos"), Topics: []string{"orders"}},
			// Its Secret is not written yet.
			{Name: "billing", User: "source-billing", PasswordFile: filepath.Join(dir, "billing"), Topics: []string{"invoices"}},
		},
		Limiter: NewLimiter(3, 5*time.Minute, func() time.Time { return f.now }),
	})
	return f
}

// do sends a request as the client at 203.0.113.7, with credentials unless
// username is empty.
func (f *fixture) do(t *testing.T, method, path, username, password, body string) (int, string) {
	t.Helper()
	request := httptest.NewRequest(method, "https://registry.acme.kafka.changeport.test"+path, strings.NewReader(body))
	request.RemoteAddr = "203.0.113.7:51234"
	if username != "" {
		request.SetBasicAuth(username, password)
	}
	if f.ctx != nil {
		request = request.WithContext(f.ctx)
	}
	recorder := httptest.NewRecorder()
	f.gateway.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String()
}

func TestGatewayProxiesTheConfluentAPI(t *testing.T) {
	f := newFixture(t)
	status, body := f.do(t, http.MethodGet, "/schemas/ids/7", "admin", f.password, "")
	if status != http.StatusOK || body != `{"id":7}` {
		t.Errorf("GET /schemas/ids/7 = %d %s", status, body)
	}
	status, _ = f.do(t, http.MethodPost, "/subjects/orders-value/versions", "admin", f.password, `{"schema":"\"string\""}`)
	if status != http.StatusOK {
		t.Errorf("registering a schema of the customer's own topic = %d", status)
	}
	want := []string{"GET /apis/ccompat/v7/schemas/ids/7 ", `POST /apis/ccompat/v7/subjects/orders-value/versions {"schema":"\"string\""}`}
	if strings.Join(f.registry.requests, "\n") != strings.Join(want, "\n") {
		t.Errorf("the registry got\n%s\nwant\n%s", strings.Join(f.registry.requests, "\n"), strings.Join(want, "\n"))
	}
	// The registry never sees the customer's credentials.
	for _, header := range f.registry.headers {
		if header.Get("Authorization") != "" {
			t.Error("the registry got the customer's credentials")
		}
	}
}

// The registry gets the path the gateway's rules saw, each segment escaped
// anew: a subject's escaped slash stays one, and a semicolon, which the
// registry would take as the start of parameters, stays part of a subject.
func TestGatewayServesEachPartOfTheConfluentAPI(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct{ method, path, forwarded string }{
		{http.MethodGet, "/", "/"},
		{http.MethodGet, "/subjects", "/subjects"},
		{http.MethodGet, "/subjects/", "/subjects/"},
		{http.MethodGet, "/subjects/orders-value/versions/latest", "/subjects/orders-value/versions/latest"},
		{http.MethodGet, "/subjects/a%2Fb-value/versions", "/subjects/a%2Fb-value/versions"},
		{http.MethodGet, "/subjects/orders-value?deleted=true", "/subjects/orders-value?deleted=true"},
		{http.MethodGet, "/schemas/ids/7", "/schemas/ids/7"},
		{http.MethodGet, "/config", "/config"},
		{http.MethodGet, "/config/orders-value?defaultToGlobal=true", "/config/orders-value?defaultToGlobal=true"},
		{http.MethodGet, "/mode", "/mode"},
		{http.MethodGet, "/compatibility/subjects/orders-value/versions/latest", "/compatibility/subjects/orders-value/versions/latest"},
		{http.MethodGet, "/contexts", "/contexts"},
		{http.MethodPost, "/subjects/a%2Fb-value/versions?normalize=true", "/subjects/a%2Fb-value/versions?normalize=true"},
		{http.MethodPut, "/config/;x", "/config/%3Bx"},
		{http.MethodPut, "/config/orders-value;x", "/config/orders-value%3Bx"},
	} {
		f.registry.requests = nil
		if status, body := f.do(t, c.method, c.path, "admin", f.password, ""); status != http.StatusOK {
			t.Errorf("%s %s = %d %s, want 200", c.method, c.path, status, body)
			continue
		}
		want := c.method + " /apis/ccompat/v7" + c.forwarded + " "
		if len(f.registry.requests) != 1 || f.registry.requests[0] != want {
			t.Errorf("%s %s reached the registry as %q, want %q", c.method, c.path, f.registry.requests, want)
		}
	}
}

// The registry answers such paths with 404 today, but the gateway's rules
// must not rest on how its upstream treats them.
func TestGatewayRefusesPathsItDoesNotServe(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct {
		method, path string
		status       int
	}{
		{http.MethodDelete, "/x/../subjects/app.public.orders-value", http.StatusBadRequest},
		{http.MethodDelete, "/subjects/x/../app.public.orders-value", http.StatusBadRequest},
		{http.MethodPut, "/x/%2e%2e/config", http.StatusBadRequest},
		{http.MethodGet, "/%2E%2E/registry/v3/groups", http.StatusBadRequest},
		{http.MethodGet, "/subjects//versions", http.StatusBadRequest},
		{http.MethodGet, "//subjects", http.StatusBadRequest},
		{http.MethodPut, "//", http.StatusBadRequest},
		{http.MethodGet, "/./subjects", http.StatusBadRequest},
		{http.MethodGet, "/subjects/%2e/versions", http.StatusBadRequest},
		{http.MethodGet, "/registry/v3/groups", http.StatusNotFound},
		{http.MethodGet, "/apis/ccompat/v7/subjects", http.StatusNotFound},
		{http.MethodPost, "/exporters", http.StatusNotFound},
		// Clients only list contexts; the registry has none below.
		{http.MethodDelete, "/contexts/.ctx/subjects/app.public.orders-value", http.StatusNotFound},
	} {
		status, body := f.do(t, c.method, c.path, "admin", f.password, `{}`)
		var refusal struct {
			Message string `json:"message"`
		}
		if status != c.status || json.Unmarshal([]byte(body), &refusal) != nil || refusal.Message != "The registry does not serve this path." {
			t.Errorf("%s %s = %d %s, want %d and the gateway's message", c.method, c.path, status, body, c.status)
		}
	}
	if len(f.registry.requests) != 0 {
		t.Errorf("the registry got requests:\n%s", strings.Join(f.registry.requests, "\n"))
	}
	// Credentials come first: a client without them learns nothing of paths.
	if status, _ := f.do(t, http.MethodGet, "/x/../subjects", "", "", ""); status != http.StatusUnauthorized {
		t.Errorf("an unclean path without credentials = %d, want 401", status)
	}
}

func TestGatewayHidesThePlatformsSubjects(t *testing.T) {
	f := newFixture(t)
	status, body := f.do(t, http.MethodGet, "/subjects", "admin", f.password, "")
	var subjects []string
	if err := json.Unmarshal([]byte(body), &subjects); status != http.StatusOK || err != nil {
		t.Fatalf("GET /subjects = %d %s", status, body)
	}
	if strings.Join(subjects, ",") != "orders-value,app.public.orders-key,app.public.orders-value" {
		t.Errorf("subjects = %v, want the platform's left out", subjects)
	}
}

func TestGatewayRefusesWrongCredentials(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct{ username, password string }{{"", ""}, {"admin", "wrong"}, {"other", "Kafka-p4ssword"}} {
		status, body := f.do(t, http.MethodGet, "/subjects", c.username, c.password, "")
		if status != http.StatusUnauthorized || !strings.Contains(body, "Use your Kafka credentials") {
			t.Errorf("%q/%q: %d %s, want 401", c.username, c.password, status, body)
		}
	}
	if len(f.registry.requests) != 0 {
		t.Errorf("the registry got %v", f.registry.requests)
	}
}

func TestGatewayLimitsFailedAttempts(t *testing.T) {
	f := newFixture(t)
	for range 3 {
		f.do(t, http.MethodGet, "/subjects", "admin", "wrong", "")
	}
	// After three failures, even the right password waits.
	status, body := f.do(t, http.MethodGet, "/subjects", "admin", f.password, "")
	if status != http.StatusTooManyRequests || !strings.Contains(body, "Too many failed attempts") {
		t.Errorf("after 3 failures: %d %s, want 429", status, body)
	}
	// Once the window has passed, it may try again.
	f.now = f.now.Add(5 * time.Minute)
	if status, _ := f.do(t, http.MethodGet, "/subjects", "admin", f.password, ""); status != http.StatusOK {
		t.Errorf("after the window: %d, want 200", status)
	}
}

func TestGatewayRefusesChangesToSourcesSchemas(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct {
		method, path string
		refused      bool
	}{
		{http.MethodDelete, "/subjects/app.public.orders-value", true},
		{http.MethodDelete, "/subjects/app.public.orders-value/versions/1", true},
		{http.MethodPost, "/subjects/app.public.orders-value/versions", true},
		{http.MethodPut, "/config/app.public.orders-value", true},
		{http.MethodDelete, "/config/app.public.orders-value", true},
		{http.MethodPut, "/config", true},
		{http.MethodPut, "/mode", true},
		{http.MethodPut, "/mode/orders-value", true},
		// The records' own subjects, named with underscores for dashes.
		{http.MethodDelete, "/subjects/shop_db.public.orders.Value", true},
		{http.MethodDelete, "/subjects/shop-db.public.orders-key", true},
		{http.MethodDelete, "/subjects/changeport.cdc.heartbeat.app-value", true},
		// An escaped slash does not hide a subject.
		{http.MethodDelete, "/subjects/app.public%2Forders-value", true},
		// Reading, and looking a schema up, change nothing.
		{http.MethodGet, "/subjects/app.public.orders-value/versions/latest", false},
		{http.MethodPost, "/subjects/app.public.orders-value", false},
		{http.MethodPost, "/compatibility/subjects/app.public.orders-value/versions/latest", false},
		// The customer's own subjects are theirs.
		{http.MethodDelete, "/subjects/refunds-value", false},
		{http.MethodPut, "/config/refunds-value", false},
		{http.MethodDelete, "/subjects/apples.public.orders-value", false},
	} {
		status, body := f.do(t, c.method, c.path, "admin", f.password, `{}`)
		if refused := status == http.StatusForbidden; refused != c.refused {
			t.Errorf("%s %s = %d %s, want refused %t", c.method, c.path, status, body, c.refused)
		}
	}
}

func TestGatewayReadsANewPassword(t *testing.T) {
	f := newFixture(t)
	if err := os.WriteFile(f.gateway.config.PasswordFile, []byte("rotated\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if status, _ := f.do(t, http.MethodGet, "/subjects", "admin", "rotated", ""); status != http.StatusOK {
		t.Errorf("with the new password: %d", status)
	}
}

func TestGatewayWithoutTheRegistry(t *testing.T) {
	f := newFixture(t)
	f.registry.server.Close()
	status, body := f.do(t, http.MethodGet, "/subjects", "admin", f.password, "")
	if status != http.StatusBadGateway || !strings.Contains(body, "not reachable right now") {
		t.Errorf("without the registry: %d %s", status, body)
	}
}

func TestCertificateReloads(t *testing.T) {
	dir := t.TempDir()
	certificate := &Certificate{CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key")}
	if _, err := certificate.Get(nil); err == nil {
		t.Fatal("Get() without files succeeded")
	}
	writePair := func(name string) {
		cert, key := selfSigned(t, name)
		if err := os.WriteFile(certificate.CertFile, cert, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(certificate.KeyFile, key, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writePair("first.example")
	first, err := certificate.Get(nil)
	if err != nil || first.Leaf.DNSNames[0] != "first.example" {
		t.Fatalf("Get() = %v, %v", first, err)
	}
	// cert-manager renews it.
	later := time.Now().Add(time.Minute)
	writePair("second.example")
	for _, file := range []string{certificate.CertFile, certificate.KeyFile} {
		_ = os.Chtimes(file, later, later)
	}
	second, err := certificate.Get(nil)
	if err != nil || second.Leaf.DNSNames[0] != "second.example" {
		t.Errorf("after renewal, Get() = %v, %v", second.Leaf.DNSNames, err)
	}
	// A half-written pair keeps the last one.
	_ = os.WriteFile(certificate.KeyFile, []byte("garbage"), 0o600)
	_ = os.Chtimes(certificate.KeyFile, later.Add(time.Minute), later.Add(time.Minute))
	if kept, err := certificate.Get(nil); err != nil || kept != second {
		t.Errorf("with a broken key, Get() = %v, %v; want the last pair", kept, err)
	}
}

// A custom source's user reads what admin reads, and registers its topics'
// schemas, under the subjects of the serializers' default strategy.
func TestGatewayLetsACustomSourceRegisterItsTopicsSchemas(t *testing.T) {
	f := newFixture(t)
	f.registry.answers["POST /subjects/refunds-value"] = found
	for _, c := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/subjects", http.StatusOK},
		{http.MethodGet, "/subjects/refunds-value/versions/latest", http.StatusOK},
		{http.MethodGet, "/config/orders-value", http.StatusOK},
		{http.MethodPost, "/subjects/orders-value/versions", http.StatusOK},
		{http.MethodPost, "/subjects/payments-value/versions?normalize=true", http.StatusOK},
		// Looking a schema up, and checking a schema's compatibility, change
		// nothing.
		{http.MethodPost, "/subjects/refunds-value", http.StatusOK},
		{http.MethodPost, "/compatibility/subjects/orders-value/versions/latest", http.StatusOK},
	} {
		if status, body := f.do(t, c.method, c.path, "source-shop-app", f.shopPassword, `{"schema":"\"string\""}`); status != c.status {
			t.Errorf("%s %s = %d %s, want %d", c.method, c.path, status, body, c.status)
		}
	}
	// Two sources may write a topic: each registers its schemas.
	if status, body := f.do(t, http.MethodPost, "/subjects/orders-value/versions", "source-pos", "p0s-p4ssword", `{}`); status != http.StatusOK {
		t.Errorf("pos registering orders-value = %d %s, want 200", status, body)
	}
	if status, _ := f.do(t, http.MethodPost, "/subjects/payments-value/versions", "source-pos", "p0s-p4ssword", `{}`); status != http.StatusForbidden {
		t.Errorf("pos registering payments-value = %d, want 403", status)
	}
}

func TestGatewayKeepsACustomSourceToItsTopics(t *testing.T) {
	f := newFixture(t)
	strategy := "Custom source shop-app registers schemas only under its topics' subjects, <topic>-key and <topic>-value, as the serializers' default subject name strategy, TopicNameStrategy, names them."
	only := "Custom source shop-app may only register its topics' schemas; an admin's credentials change the rest."
	for _, c := range []struct{ method, path, message string }{
		{http.MethodPost, "/subjects/refunds-value/versions", strategy},
		// The record name strategies, for its own topic.
		{http.MethodPost, "/subjects/com.acme.Order/versions", strategy},
		{http.MethodPost, "/subjects/orders-com.acme.Order/versions", strategy},
		{http.MethodPost, "/subjects/invoices-value/versions", strategy},
		{http.MethodDelete, "/subjects/refunds-value", only},
		{http.MethodPut, "/config/refunds-value", only},
		{http.MethodDelete, "/config/refunds-value", only},
		{http.MethodPut, "/config", "The registry's global compatibility is the platform's to set."},
	} {
		status, body := f.do(t, c.method, c.path, "source-shop-app", f.shopPassword, `{"schema":"\"string\""}`)
		var refusal struct {
			Message string `json:"message"`
		}
		if status != http.StatusForbidden || json.Unmarshal([]byte(body), &refusal) != nil || refusal.Message != c.message {
			t.Errorf("%s %s = %d %s, want 403 saying %q", c.method, c.path, status, body, c.message)
		}
	}
	if len(f.registry.requests) != 0 {
		t.Errorf("the registry got requests:\n%s", strings.Join(f.registry.requests, "\n"))
	}
}

// A custom source's topics hold their schemas to the platform's rules, for
// admin too: their compatibility stays FULL_TRANSITIVE, and their versions
// stay.
func TestGatewayHoldsCustomSourcesSubjectsToTheirRules(t *testing.T) {
	f := newFixture(t)
	for _, user := range []struct{ name, password string }{{"admin", f.password}, {"source-shop-app", f.shopPassword}} {
		for _, c := range []struct{ method, path, message string }{
			{http.MethodPut, "/config/orders-value", "The compatibility of orders-value is the platform's to set, for custom source shop-app: every version must read, and be read by, every other."},
			{http.MethodDelete, "/config/payments-key", "The compatibility of payments-key is the platform's to set, for custom source shop-app: every version must read, and be read by, every other."},
			{http.MethodDelete, "/subjects/orders-value", "The schemas of orders-value belong to custom source shop-app, whose topic's consumers may still read them, and cannot be deleted."},
			{http.MethodDelete, "/subjects/orders-value/versions/1", "The schemas of orders-value belong to custom source shop-app, whose topic's consumers may still read them, and cannot be deleted."},
			{http.MethodPut, "/config/invoices-value", "The compatibility of invoices-value is the platform's to set, for custom source billing: every version must read, and be read by, every other."},
		} {
			status, body := f.do(t, c.method, c.path, user.name, user.password, `{}`)
			var refusal struct {
				Message string `json:"message"`
			}
			if status != http.StatusForbidden || json.Unmarshal([]byte(body), &refusal) != nil || refusal.Message != c.message {
				t.Errorf("%s: %s %s = %d %s, want 403 saying %q", user.name, c.method, c.path, status, body, c.message)
			}
		}
	}
	// admin's own topics stay its own.
	if status, body := f.do(t, http.MethodPut, "/config/refunds-value", "admin", f.password, `{}`); status != http.StatusOK {
		t.Errorf("admin changing the compatibility of its own topic = %d %s", status, body)
	}
}

// keySchema is a key's schema, as the registry holds it, by its field's
// type.
func keySchema(fieldType string) string {
	return fmt.Sprintf(`{"type":"record","name":"Key","fields":[{"name":"id","type":%q}]}`, fieldType)
}

// keyRegistration is the body of registering a key's schema.
func keyRegistration(fieldType string) string {
	body, _ := json.Marshal(map[string]string{"schema": keySchema(fieldType)})
	return string(body)
}

// A topic's key never changes: its fields are the warehouse table's merge
// key. A registration under a custom source's key subject passes only for
// its first version or the same schema, for every user.
func TestGatewayKeepsACustomSourcesKeys(t *testing.T) {
	refused := "The key of topic payments, of custom source shop-app, can't change: its fields are what destinations merge rows by. Write to a new topic."
	unreachable := "The schema registry is not reachable right now. Try again shortly."
	for _, c := range []struct {
		name string
		// keys are the key subject's versions' field types, and deleted
		// those deleted.
		keys    []string
		deleted []int
		// path is the registration's, under the key subject.
		path       string
		registered string
		// race registers another key as the registry gets the gateway's;
		// with goesAway, the client goes away as it does; with otherLoser,
		// another loser of the race takes the gateway's version back first.
		race       string
		goesAway   bool
		otherLoser bool
		// otherLoserDeleted has the other loser only mark it deleted.
		otherLoserDeleted bool
		answers           map[string]answer
		status            int
		message           string
		// versions are the key subject's live versions' field types after.
		versions []string
	}{
		{name: "the first version", registered: "long", status: http.StatusOK, versions: []string{"long"}},
		{name: "the same schema", keys: []string{"long"}, registered: "long", status: http.StatusOK, versions: []string{"long"}},
		{name: "another schema", keys: []string{"long"}, registered: "string", status: http.StatusConflict, message: refused, versions: []string{"long"}},
		// Two first registrations race, through either replica: the one
		// whose schema is the second version is taken back.
		{name: "a second first version", race: "string", registered: "long", status: http.StatusConflict, message: refused, versions: []string{"string"}},
		{name: "the first of two first versions", race: "long", registered: "long", status: http.StatusOK, versions: []string{"long"}},
		// The version is taken back even if the client does not wait.
		{name: "a second first version of a client that goes away", race: "string", goesAway: true, registered: "long", status: http.StatusConflict, message: refused, versions: []string{"string"}},
		{name: "a second first version another loser took back", race: "string", otherLoser: true, registered: "long", status: http.StatusConflict, message: refused, versions: []string{"string"}},
		{name: "a second first version another loser is taking back", race: "string", otherLoserDeleted: true, registered: "long", status: http.StatusConflict, message: refused, versions: []string{"string"}},
		// A topic may join with a key of two versions, which the rule keeps
		// as they are: its producer registers its current one as it starts.
		{name: "the current key of two", keys: []string{"long", "string"}, registered: "string", status: http.StatusOK, versions: []string{"long", "string"}},
		{name: "another key of two", keys: []string{"long", "string"}, registered: "int", status: http.StatusConflict, message: refused, versions: []string{"long", "string"}},
		// A subject whose versions were all deleted has no key.
		{name: "a key whose versions were deleted", keys: []string{"long"}, deleted: []int{1}, registered: "string", status: http.StatusOK, versions: []string{"string"}},
		// Looking up deleted versions finds an old key, which registering
		// would bring back as the latest.
		{
			name: "an old key asked for with its deleted versions", keys: []string{"long", "string"}, deleted: []int{1},
			path: "/subjects/payments-key/versions?deleted=true", registered: "long", status: http.StatusConflict, message: refused, versions: []string{"string"},
		},
		{
			name: "a registry that cannot say", registered: "long", status: http.StatusBadGateway, message: unreachable,
			answers: map[string]answer{"POST /subjects/payments-key": {http.StatusInternalServerError, `{"error_code":50001,"message":"boom"}`}},
		},
		// The registry's own refusal of a first version, such as of a schema
		// that is no Avro, reaches the client as it is.
		{
			name: "a first version the registry refuses", registered: "long", status: http.StatusUnprocessableEntity, message: "Invalid schema",
			answers: map[string]answer{"POST /subjects/payments-key/versions": {http.StatusUnprocessableEntity, `{"error_code":42201,"message":"Invalid schema"}`}},
		},
	} {
		for _, user := range []string{"admin", "source-shop-app"} {
			t.Run(c.name+" as "+user, func(t *testing.T) {
				f := newFixture(t)
				for _, key := range c.keys {
					f.registry.register("payments-key", keySchema(key))
				}
				for _, number := range c.deleted {
					f.registry.keys["payments-key"][number-1].deleted = true
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				f.ctx = ctx
				if c.race != "" {
					f.registry.beforeRegistering = func() {
						f.registry.beforeRegistering = nil
						f.registry.register("payments-key", keySchema(c.race))
						if c.goesAway {
							cancel()
						}
					}
				}
				if c.otherLoser || c.otherLoserDeleted {
					f.registry.beforeDeleting = func(subject string, number int) {
						f.registry.beforeDeleting = nil
						i := slices.IndexFunc(f.registry.keys[subject], func(v version) bool { return v.number == number })
						if c.otherLoserDeleted {
							f.registry.keys[subject][i].deleted = true
							return
						}
						f.registry.keys[subject] = slices.Delete(f.registry.keys[subject], i, i+1)
					}
				}
				maps.Copy(f.registry.answers, c.answers)
				password := f.password
				if user != "admin" {
					password = f.shopPassword
				}
				path := c.path
				if path == "" {
					path = "/subjects/payments-key/versions?normalize=true"
				}
				status, body := f.do(t, http.MethodPost, path, user, password, keyRegistration(c.registered))
				var answer struct {
					ID      int    `json:"id"`
					Message string `json:"message"`
				}
				_ = json.Unmarshal([]byte(body), &answer)
				if (status != c.status || answer.Message != c.message) && !c.goesAway {
					t.Fatalf("registering = %d %s, want %d %q", status, body, c.status, c.message)
				}
				if status == http.StatusOK && answer.ID != f.registry.ids[keySchema(c.registered)] {
					t.Errorf("registering answered ID %d, want %d", answer.ID, f.registry.ids[keySchema(c.registered)])
				}
				var versions []string
				for _, v := range f.registry.keys["payments-key"] {
					if !v.deleted {
						versions = append(versions, v.schema)
					}
				}
				want := make([]string, len(c.versions))
				for i, key := range c.versions {
					want[i] = keySchema(key)
				}
				if !slices.Equal(versions, want) {
					t.Errorf("the key's versions are %v, want %v", versions, want)
				}
				// The registry sees only the query the serializers send.
				for _, request := range f.registry.requests {
					if strings.Contains(request, "deleted=") {
						t.Errorf("the registry got %s", request)
					}
				}
			})
		}
	}
	// Another topic's keys are its own.
	f := newFixture(t)
	f.registry.register("refunds-key", keySchema("long"))
	if status, _ := f.do(t, http.MethodPost, "/subjects/refunds-key/versions", "admin", f.password, keyRegistration("string")); status != http.StatusOK || len(f.registry.requests) != 1 {
		t.Errorf("admin registering a key of its own topic = %d, with the registry getting %v", status, f.registry.requests)
	}
}

// Two sources may write a topic: a refusal names the one that registers.
func TestGatewayNamesTheSourceThatRegistersAKey(t *testing.T) {
	f := newFixture(t)
	f.registry.register("orders-key", keySchema("long"))
	status, body := f.do(t, http.MethodPost, "/subjects/orders-key/versions", "source-pos", "p0s-p4ssword", keyRegistration("string"))
	if want := "custom source pos,"; status != http.StatusConflict || !strings.Contains(body, want) {
		t.Errorf("pos registering another key of orders = %d %s, want 409 naming %q", status, body, want)
	}
}

// Apicurio files a subject in the group its X-Registry-GroupId header names,
// where none of the platform's rules hold; the registry's headers stay the
// gateway's.
func TestGatewayKeepsTheRegistrysHeaders(t *testing.T) {
	for _, path := range []string{"/subjects/orders-value/versions", "/subjects/payments-key/versions"} {
		f := newFixture(t)
		request := httptest.NewRequest(http.MethodPost, "https://registry.acme.kafka.changeport.test"+path, strings.NewReader(keyRegistration("long")))
		request.RemoteAddr = "203.0.113.7:51234"
		request.SetBasicAuth("source-shop-app", f.shopPassword)
		request.Header.Set("X-Registry-GroupId", "anything")
		request.Header.Set("X-Registry-ArtifactType", "AVRO")
		recorder := httptest.NewRecorder()
		f.gateway.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Errorf("POST %s = %d %s", path, recorder.Code, recorder.Body)
		}
		for _, header := range f.registry.headers {
			for name := range header {
				if strings.HasPrefix(name, "X-Registry-") {
					t.Errorf("POST %s: the registry got header %s", path, name)
				}
			}
		}
	}
}

// A password file of only a newline holds no password.
func TestGatewayTakesNoEmptyPassword(t *testing.T) {
	f := newFixture(t)
	if err := os.WriteFile(f.gateway.config.CustomSources[2].PasswordFile, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if status, body := f.do(t, http.MethodGet, "/subjects", "source-billing", "", ""); status != http.StatusUnauthorized {
		t.Errorf("an empty password = %d %s, want 401", status, body)
	}
}

// The registry takes a method whatever its case, as post for POST: the
// gateway serves only the methods the API has, by their exact names, so
// that its rules see each request as the registry will.
func TestGatewayServesOnlyTheAPIsMethods(t *testing.T) {
	for _, method := range []string{"post", "delete", "get", "Put", "PATCH", "OPTIONS", "TRACE"} {
		f := newFixture(t)
		status, body := f.do(t, method, "/subjects/payments-key/versions", "admin", f.password, keyRegistration("string"))
		if status != http.StatusMethodNotAllowed || len(f.registry.requests) != 0 {
			t.Errorf("%s = %d %s, with the registry getting %v; want 405", method, status, body, f.registry.requests)
		}
	}
}

// A client that takes compressed answers, as Python's requests does, gets
// the list of subjects without the platform's too.
func TestGatewayHidesThePlatformsSubjectsFromCompressingClients(t *testing.T) {
	f := newFixture(t)
	request := httptest.NewRequest(http.MethodGet, "https://registry.acme.kafka.changeport.test/subjects", http.NoBody)
	request.RemoteAddr = "203.0.113.7:51234"
	request.SetBasicAuth("admin", f.password)
	request.Header.Set("Accept-Encoding", "gzip, deflate")
	recorder := httptest.NewRecorder()
	f.gateway.ServeHTTP(recorder, request)
	body := recorder.Body.Bytes()
	if recorder.Header().Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		body, _ = io.ReadAll(zr)
	}
	if recorder.Code != http.StatusOK || strings.Contains(string(body), "changeport.") {
		t.Errorf("GET /subjects = %d %s, want the platform's left out", recorder.Code, body)
	}
}

// A list of subjects the gateway cannot read is no list it can leave the
// platform's out of.
func TestGatewayAnswersNoListOfSubjectsItCannotRead(t *testing.T) {
	f := newFixture(t)
	f.registry.answers["GET /subjects"] = answer{http.StatusOK, `["changeport.cdc.heartbeat.app-value"`}
	if status, body := f.do(t, http.MethodGet, "/subjects", "admin", f.password, ""); status != http.StatusBadGateway || strings.Contains(body, "changeport.") {
		t.Errorf("GET /subjects = %d %s, want 502", status, body)
	}
}

// Every user's password is read for each check, so that the time a check
// takes does not tell which usernames exist.
func TestGatewayReadsEveryPasswordForEachCheck(t *testing.T) {
	f := newFixture(t)
	read := map[string]int{}
	f.gateway.readFile = func(name string) ([]byte, error) {
		read[filepath.Base(name)]++
		return os.ReadFile(name)
	}
	for _, username := range []string{"admin", "source-shop-app", "nobody"} {
		clear(read)
		f.do(t, http.MethodGet, "/subjects", username, "wrong", "")
		if want := map[string]int{"password": 1, "shop-app": 1, "pos": 1, "billing": 1}; !maps.Equal(read, want) {
			t.Errorf("checking %s read %v, want %v", username, read, want)
		}
	}
}

// A Postgres source's subjects are named after its topics, and its records'
// after their Avro names, which hold no dash: a topic of the customer's
// own whose name starts with the source's name in underscores is theirs.
func TestGatewayLeavesTopicsNamedLikeASourcesRecordsToTheCustomer(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct {
		path   string
		status int
	}{
		{"/subjects/shop_db.orders-value/versions", http.StatusOK},
		{"/subjects/shop_db.public.orders.Value/versions", http.StatusForbidden},
		{"/subjects/shop-db.public.orders-value/versions", http.StatusForbidden},
	} {
		if status, body := f.do(t, http.MethodPost, c.path, "admin", f.password, `{}`); status != c.status {
			t.Errorf("POST %s = %d %s, want %d", c.path, status, body, c.status)
		}
	}
}

func TestGatewayRefusesACustomSourcesWrongCredentials(t *testing.T) {
	passwords := newFixture(t)
	for _, c := range []struct{ username, password string }{
		{"source-shop-app", "wrong"},
		{"source-shop-app", passwords.password},
		{"admin", passwords.shopPassword},
		// A source whose Secret is not written yet has no user.
		{"source-billing", ""},
		{"source-billing", "anything"},
	} {
		f := newFixture(t)
		if status, body := f.do(t, http.MethodGet, "/subjects", c.username, c.password, ""); status != http.StatusUnauthorized {
			t.Errorf("%q/%q: %d %s, want 401", c.username, c.password, status, body)
		}
	}
}

// The custom source controller learns which sources a gateway knows, and by
// the password's digest whether it has the one Strimzi wrote last, but no
// password.
func TestGatewayListsTheCustomSourcesItKnows(t *testing.T) {
	f := newFixture(t)
	list := func() string {
		recorder := httptest.NewRecorder()
		f.gateway.ServeKnownSources(recorder, httptest.NewRequest(http.MethodGet, KnownSourcesPath, http.NoBody))
		if recorder.Code != http.StatusOK {
			t.Fatalf("GET %s = %d", KnownSourcesPath, recorder.Code)
		}
		return recorder.Body.String()
	}
	var known []KnownSource
	if err := json.Unmarshal([]byte(list()), &known); err != nil {
		t.Fatal(err)
	}
	want := []KnownSource{
		{Name: "shop-app", Topics: []string{"orders", "payments"}, Digest: PasswordDigest([]byte(f.shopPassword))},
		{Name: "pos", Topics: []string{"orders"}, Digest: PasswordDigest([]byte("p0s-p4ssword"))},
		{Name: "billing", Topics: []string{"invoices"}},
	}
	if !reflect.DeepEqual(known, want) {
		t.Errorf("known sources = %+v, want %+v", known, want)
	}
	if body := list(); strings.Contains(body, f.shopPassword) {
		t.Errorf("the list gives a password away: %s", body)
	}
	file := f.gateway.config.CustomSources[0].PasswordFile
	if err := os.WriteFile(file, []byte("a-new-one"), 0o600); err != nil {
		t.Fatal(err)
	}
	if body := list(); !strings.Contains(body, PasswordDigest([]byte("a-new-one"))) {
		t.Errorf("the list misses the new password: %s", body)
	}
	// Customers' clients can't ask for it.
	if status, _ := f.do(t, http.MethodGet, KnownSourcesPath, "admin", f.password, ""); status != http.StatusNotFound {
		t.Errorf("GET %s as a customer = %d, want 404", KnownSourcesPath, status)
	}
}
