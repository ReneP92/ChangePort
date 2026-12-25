// Package registrygateway is the gateway customers reach a customer's schema
// registry through, from the internet (docs/cdc.md). It serves the registry's
// Confluent-compatible API at its root, so that a Confluent client's
// schema.registry.url is the gateway's address. It lets in only the
// customer's Kafka user and its custom sources' users, with their passwords,
// and limits failed attempts. It refuses changes to the schemas of the
// customer's Postgres sources and of the platform, and hides the platform's
// subjects. A custom source's user registers only its topics' schemas, and
// nobody changes a custom source's rules or a topic's key
// (docs/custom-sources.md).
package registrygateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// platformPrefix starts the subjects of the platform's own topics, such as
// the sources' heartbeats and notifications.
const platformPrefix = "changeport."

// HealthPort is the port a gateway answers the kubelet and the custom source
// controller on, inside the Kubernetes cluster.
const HealthPort = 8080

// KnownSourcesPath is where a gateway lists the custom sources it knows, on
// HealthPort.
const KnownSourcesPath = "/custom-sources"

// maxBody caps a request's body: a schema, or a schema to check.
const maxBody = 8 << 20

// Config configures a Gateway.
type Config struct {
	// Upstream is the registry's Confluent-compatible API, such as
	// http://changeport-registry.customer-acme.svc:8080/apis/ccompat/v7.
	Upstream *url.URL
	// Username is the customer's Kafka user, whose password is in
	// PasswordFile. The file is read for each check, so that a new password
	// takes effect at once.
	Username     string
	PasswordFile string
	// Sources are the names of the customer's Postgres sources, whose
	// subjects customers may read but not change.
	Sources []string
	// CustomSources are the customer's custom sources (docs/custom-sources.md),
	// each of whose users registers the schemas of its topics.
	CustomSources []CustomSource
	// Limiter limits failed attempts; nil uses NewLimiter's defaults.
	Limiter *Limiter
	Logger  *slog.Logger
}

// CustomSource is a custom source, whose user registers the schemas of its
// topics.
type CustomSource struct {
	Name string
	// User is its Kafka user, whose password is in PasswordFile, read for
	// each check. Strimzi writes the password once it has made the user;
	// until then the file is missing, and the user cannot sign in.
	User         string
	PasswordFile string
	Topics       []string
}

// Gateway is the http.Handler of the registry gateway.
type Gateway struct {
	config Config
	proxy  *httputil.ReverseProxy
	// client looks schemas up in the registry, for the key rule.
	client *http.Client
	// readFile reads a password file.
	readFile func(name string) ([]byte, error)
}

// New returns a Gateway.
func New(config Config) *Gateway {
	if config.Limiter == nil {
		config.Limiter = NewLimiter(10, 5*time.Minute, time.Now)
	}
	if config.Logger == nil {
		config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	upstream := config.Upstream
	g := &Gateway{config: config, client: &http.Client{Timeout: 30 * time.Second}, readFile: os.ReadFile}
	g.proxy = &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(upstream)
			// The registry inside the cluster takes no credentials, and
			// should not see the customer's.
			r.Out.Header.Del("Authorization")
			r.Out.Header.Del("Cookie")
			// The transport asks for compressed answers itself and
			// decompresses them, so that the list of subjects can be read.
			r.Out.Header.Del("Accept-Encoding")
			// Apicurio files subjects in the group X-Registry-GroupId names,
			// where none of the rules hold.
			for name := range r.Out.Header {
				if strings.HasPrefix(name, "X-Registry-") {
					r.Out.Header.Del(name)
				}
			}
		},
		ModifyResponse: g.hidePlatformSubjects,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			config.Logger.Warn("the registry did not answer", "path", r.URL.Path, "error", err.Error())
			writeError(w, http.StatusBadGateway, 50201, "The schema registry is not reachable right now. Try again shortly.")
		},
	}
	return g
}

// ServeHTTP implements http.Handler.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// The registry takes a method whatever its case, post as POST, while
	// the rules compare methods by name.
	if !slices.Contains(methods, r.Method) {
		w.Header().Set("Allow", strings.Join(methods, ", "))
		writeError(w, http.StatusMethodNotAllowed, 40501, "The registry does not serve this method.")
		return
	}
	client := clientAddress(r)
	if !g.config.Limiter.Allowed(client) {
		w.Header().Set("Retry-After", strconv.Itoa(int(g.config.Limiter.window.Seconds())))
		writeError(w, http.StatusTooManyRequests, 42901, "Too many failed attempts. Try again later.")
		return
	}
	caller, ok := g.authenticated(r)
	if !ok {
		g.config.Limiter.Fail(client)
		g.config.Logger.Info("refused credentials", "client", client)
		w.Header().Set("WWW-Authenticate", `Basic realm="Changeport schema registry", charset="UTF-8"`)
		writeError(w, http.StatusUnauthorized, 40101, "Use your Kafka credentials: the username and password of your client.properties.")
		return
	}
	segments, status := servable(r.URL)
	if status != 0 {
		g.config.Logger.Info("refused a path", "client", client, "method", r.Method, "path", r.URL.EscapedPath())
		writeError(w, status, status*100, "The registry does not serve this path.")
		return
	}
	forward(r.URL, segments)
	if reason := g.refusal(r.Method, segments, caller); reason != "" {
		g.config.Logger.Info("refused a change", "client", client, "user", g.userName(caller), "method", r.Method, "path", r.URL.Path)
		writeError(w, http.StatusForbidden, 40301, reason)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	if registration(r.Method, segments) {
		if source, topic, key := g.customSubject(segments[1]); key {
			if caller != nil && slices.Contains(caller.Topics, topic) {
				source = caller
			}
			g.registerKey(w, r, segments[1], source, topic)
			return
		}
	}
	g.proxy.ServeHTTP(w, r)
}

// methods are the methods of the Confluent-compatible API.
var methods = []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete}

// registration reports whether a request registers a schema under a subject.
func registration(method string, segments []string) bool {
	return method == http.MethodPost && len(segments) == 3 && segments[0] == "subjects" && segments[2] == "versions"
}

// registerKey registers a schema under a custom source topic's key subject
// only if the subject has no live version yet, or has the same schema, which
// the registry finds with other whitespace, attribute order or docs as the
// same: a topic's key never changes, as destinations merge its rows by its
// fields. A schema the subject has is registered as it is, adding no
// version. Two first versions may race, through either replica, so after
// registering a first version it checks that the schema is the subject's
// first live version, and if not takes back the version it added. The
// registry gets only the query the serializers send, as looking deleted
// versions up would find an old key.
func (g *Gateway) registerKey(w http.ResponseWriter, r *http.Request, subject string, source *CustomSource, topic string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, 41301, "The schema is too large.")
		return
	}
	query := url.Values{}
	if normalize, ok := r.URL.Query()["normalize"]; ok {
		query["normalize"] = normalize
	}
	// A client that goes away does not stop taking back a version it should
	// not have added, which would change the topic's key.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), time.Minute)
	defer cancel()
	call := func(method string, query url.Values, body []byte, segments ...string) (registryAnswer, error) {
		return g.call(ctx, method, r.Header.Get("Content-Type"), query, body, append([]string{"subjects", subject}, segments...)...)
	}
	refuse := func() {
		g.config.Logger.Info("refused a new key", "client", clientAddress(r), "subject", subject)
		writeError(w, http.StatusConflict, http.StatusConflict, fmt.Sprintf(
			"The key of topic %s, of custom source %s, can't change: its fields are what destinations merge rows by. Write to a new topic.", topic, source.Name))
	}
	unreachable := func(step string, err error) {
		g.config.Logger.Warn("the registry did not answer for a key", "subject", subject, "step", step, "error", err.Error())
		writeError(w, http.StatusBadGateway, 50201, "The schema registry is not reachable right now. Try again shortly.")
	}
	live := func() ([]int, error) {
		versions, err := call(http.MethodGet, nil, nil, "versions")
		if err != nil {
			return nil, err
		}
		var numbers []int
		if versions.status == http.StatusNotFound && versions.code == 40401 {
			return numbers, nil
		}
		if versions.status != http.StatusOK {
			return nil, fmt.Errorf("list the versions: %d %s", versions.status, versions.body)
		}
		return numbers, json.Unmarshal(versions.body, &numbers)
	}
	register := func() (registryAnswer, bool) {
		registered, err := call(http.MethodPost, query, body, "versions")
		if err != nil {
			unreachable("registration", err)
			return registered, false
		}
		if registered.status != http.StatusOK {
			registered.relay(w)
			return registered, false
		}
		return registered, true
	}

	lookup, err := call(http.MethodPost, query, body)
	switch {
	case err != nil:
		unreachable("lookup", err)
		return
	case lookup.status == http.StatusOK:
		if registered, ok := register(); ok {
			registered.relay(w)
		}
		return
	case lookup.status == http.StatusNotFound && lookup.code == 40403:
		// Another schema, unless every version was deleted. A schema that is
		// no Avro is another schema too: the registry's lookup does not
		// parse it.
		versions, err := live()
		if err != nil {
			unreachable("versions", err)
			return
		}
		if len(versions) > 0 {
			refuse()
			return
		}
	case lookup.status != http.StatusNotFound || lookup.code != 40401:
		lookup.relay(w)
		return
	}
	registered, ok := register()
	if !ok {
		return
	}
	lookup, err = call(http.MethodPost, query, body)
	if err != nil {
		unreachable("check", err)
		return
	}
	if lookup.status == http.StatusNotFound && lookup.code == 40403 {
		// Another loser of the race took the version back.
		refuse()
		return
	}
	var found struct {
		Version int `json:"version"`
	}
	if lookup.status != http.StatusOK {
		err = fmt.Errorf("the registry does not find the key it registered: %d %s", lookup.status, lookup.body)
	} else {
		err = json.Unmarshal(lookup.body, &found)
	}
	var versions []int
	if err == nil {
		versions, err = live()
	}
	if err != nil {
		unreachable("check", err)
		return
	}
	if len(versions) == 0 || found.Version == slices.Min(versions) {
		registered.relay(w)
		return
	}
	// Another first version won: this one goes, deleted, then for good,
	// unless another loser with the same schema takes it back first.
	version := strconv.Itoa(found.Version)
	for _, permanent := range []url.Values{nil, {"permanent": {"true"}}} {
		deleted, err := call(http.MethodDelete, permanent, nil, "versions", version)
		// 40402: the version is gone; 40406: it is already deleted, softly.
		if err == nil && deleted.code == 40402 {
			break
		}
		if err == nil && deleted.status != http.StatusOK && deleted.code != 40406 {
			err = fmt.Errorf("%d %s", deleted.status, deleted.body)
		}
		if err != nil {
			g.config.Logger.Error("cannot take back a second key", "subject", subject, "version", found.Version, "error", err.Error())
			writeError(w, http.StatusBadGateway, 50201, "The schema registry is not reachable right now. Try again shortly.")
			return
		}
	}
	refuse()
}

// registryAnswer is the registry's answer to the gateway's own request.
type registryAnswer struct {
	status      int
	contentType string
	body        []byte
	// code is the error code of an error.
	code int
}

// relay answers a client's request with the registry's answer.
func (a registryAnswer) relay(w http.ResponseWriter) {
	w.Header().Set("Content-Type", a.contentType)
	w.WriteHeader(a.status)
	_, _ = w.Write(a.body)
}

// call sends the registry a request under its API, of the path's segments,
// each escaped. An answer of 500 or above is an error.
func (g *Gateway) call(ctx context.Context, method, contentType string, query url.Values, body []byte, segments ...string) (registryAnswer, error) {
	target := *g.config.Upstream
	escaped := make([]string, len(segments))
	for i, segment := range segments {
		escaped[i] = url.PathEscape(segment)
	}
	target.Path = strings.TrimSuffix(target.Path, "/") + "/" + strings.Join(segments, "/")
	target.RawPath = strings.TrimSuffix(g.config.Upstream.EscapedPath(), "/") + "/" + strings.Join(escaped, "/")
	target.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return registryAnswer{}, err
	}
	if body != nil {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := g.client.Do(request)
	if err != nil {
		return registryAnswer{}, err
	}
	defer func() { _ = response.Body.Close() }()
	answer := registryAnswer{status: response.StatusCode, contentType: response.Header.Get("Content-Type")}
	if answer.body, err = io.ReadAll(io.LimitReader(response.Body, maxBody)); err != nil {
		return registryAnswer{}, err
	}
	if answer.status >= http.StatusInternalServerError {
		return registryAnswer{}, fmt.Errorf("%s %s: %d %s", method, target.Path, answer.status, answer.body)
	}
	var registryError struct {
		Code int `json:"error_code"`
	}
	if json.Unmarshal(answer.body, &registryError) == nil {
		answer.code = registryError.Code
	}
	return answer, nil
}

// authenticated reports whether the request carries the customer's Kafka
// user, or a custom source's, and its password, and returns the custom source
// whose user it is, or nil for the customer's. Usernames and passwords are
// compared as digests in constant time, and every user's password is read
// for each check, so that neither their content, their length nor which
// users exist shows in the time it takes.
func (g *Gateway) authenticated(r *http.Request) (*CustomSource, bool) {
	username, password, ok := r.BasicAuth()
	if !ok {
		return nil, false
	}
	usernameDigest, passwordDigest := sha256.Sum256([]byte(username)), sha256.Sum256([]byte(password))
	check := func(user, passwordFile string) (bool, error) {
		wantUser := sha256.Sum256([]byte(user))
		want, err := g.readFile(passwordFile)
		wantPassword := sha256.Sum256(bytes.TrimRight(want, "\n"))
		// A custom source's Secret is not written until Strimzi has made its
		// user: until then nobody signs in as it.
		return subtle.ConstantTimeCompare(usernameDigest[:], wantUser[:])&subtle.ConstantTimeCompare(passwordDigest[:], wantPassword[:]) == 1 &&
			err == nil && len(bytes.TrimRight(want, "\n")) > 0, err
	}
	var caller *CustomSource
	ok, err := check(g.config.Username, g.config.PasswordFile)
	if err != nil {
		g.config.Logger.Error("cannot read the password", "error", err.Error())
	}
	for i := range g.config.CustomSources {
		if matched, _ := check(g.config.CustomSources[i].User, g.config.CustomSources[i].PasswordFile); matched {
			caller, ok = &g.config.CustomSources[i], true
		}
	}
	return caller, ok
}

// KnownSource is a custom source as a gateway knows it.
type KnownSource struct {
	Name   string   `json:"name"`
	Topics []string `json:"topics"`
	// Digest is the PasswordDigest of the password its user signs in with,
	// empty while the gateway has none.
	Digest string `json:"digest,omitempty"`
}

// PasswordDigest tells a custom source's password from an earlier one
// without giving it away: Strimzi's are too long to guess.
func PasswordDigest(password []byte) string {
	digest := sha256.Sum256(bytes.TrimRight(password, "\n"))
	return hex.EncodeToString(digest[:])
}

// ServeKnownSources lists the custom sources the gateway knows now, for the
// custom source controller.
func (g *Gateway) ServeKnownSources(w http.ResponseWriter, _ *http.Request) {
	known := make([]KnownSource, len(g.config.CustomSources))
	for i, source := range g.config.CustomSources {
		known[i] = KnownSource{Name: source.Name, Topics: source.Topics}
		if password, err := g.readFile(source.PasswordFile); err == nil && len(bytes.TrimRight(password, "\n")) > 0 {
			known[i].Digest = PasswordDigest(password)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(known)
}

// userName names who signed in, for the log.
func (g *Gateway) userName(caller *CustomSource) string {
	if caller == nil {
		return g.config.Username
	}
	return caller.User
}

// refusal says why a request may not change the registry, or is empty. The
// schemas of the customer's sources, and of the platform's topics, belong to
// the platform: their versions, compatibility and mode stay as the
// connectors need them. So do the registry's global settings. A custom
// source's subjects keep the compatibility the platform sets and every
// version, which their consumers may still read; its user changes nothing
// but registering its topics' schemas.
func (g *Gateway) refusal(method string, segments []string, caller *CustomSource) string {
	if len(segments) == 0 || method == http.MethodGet || method == http.MethodHead {
		return ""
	}
	switch {
	case segments[0] == "mode":
		return "The registry's mode is the platform's to set."
	case segments[0] == "config" && len(segments) == 1:
		return "The registry's global compatibility is the platform's to set."
	case segments[0] == "config" && g.protected(segments[1]):
		return fmt.Sprintf("The compatibility of %s belongs to its Postgres source, and cannot change.", segments[1])
	case segments[0] == "subjects" && len(segments) >= 2 && g.protected(segments[1]):
		// Looking a schema up under a subject is a POST that changes nothing.
		if method == http.MethodPost && len(segments) == 2 {
			return ""
		}
		return fmt.Sprintf("The schemas of %s belong to its Postgres source, and cannot change.", segments[1])
	}
	// Looking a schema up, and checking a schema's compatibility, change
	// nothing.
	if method == http.MethodPost && (segments[0] == "subjects" && len(segments) == 2 || segments[0] == "compatibility") {
		return ""
	}
	if len(segments) >= 2 {
		if source, _, _ := g.customSubject(segments[1]); source != nil {
			switch {
			case segments[0] == "config":
				return fmt.Sprintf("The compatibility of %s is the platform's to set, for custom source %s: every version must read, and be read by, every other.", segments[1], source.Name)
			case segments[0] == "subjects" && method == http.MethodDelete:
				return fmt.Sprintf("The schemas of %s belong to custom source %s, whose topic's consumers may still read them, and cannot be deleted.", segments[1], source.Name)
			}
		}
	}
	if caller == nil {
		return ""
	}
	if registration(method, segments) {
		if slices.ContainsFunc(caller.Topics, func(topic string) bool {
			return segments[1] == topic+"-key" || segments[1] == topic+"-value"
		}) {
			return ""
		}
		return fmt.Sprintf("Custom source %s registers schemas only under its topics' subjects, <topic>-key and <topic>-value, as the serializers' default subject name strategy, TopicNameStrategy, names them.", caller.Name)
	}
	return fmt.Sprintf("Custom source %s may only register its topics' schemas; an admin's credentials change the rest.", caller.Name)
}

// customSubject returns a custom source whose topic a subject is the key or
// value subject of, the first if several write the topic, the topic, and
// whether it is the key's; the source is nil for any other subject.
func (g *Gateway) customSubject(subject string) (source *CustomSource, topic string, key bool) {
	for i := range g.config.CustomSources {
		for _, topic := range g.config.CustomSources[i].Topics {
			switch subject {
			case topic + "-key":
				return &g.config.CustomSources[i], topic, true
			case topic + "-value":
				return &g.config.CustomSources[i], topic, false
			}
		}
	}
	return nil, "", false
}

// protected reports whether a subject belongs to one of the customer's
// Postgres sources or to the platform. A source's subjects are named after
// its topics, <source>.<schema>.<table>-key and -value, and after the
// records of its schemas, whose names have the source's dashes as
// underscores.
func (g *Gateway) protected(subject string) bool {
	if strings.HasPrefix(subject, platformPrefix) {
		return true
	}
	// A record's name, as Avro's names, holds no dash; a topic's subject
	// under the source's name in underscores is the customer's own.
	record := !strings.Contains(subject, "-")
	return slices.ContainsFunc(g.config.Sources, func(source string) bool {
		return strings.HasPrefix(subject, source+".") || record && strings.HasPrefix(subject, strings.ReplaceAll(source, "-", "_")+".")
	})
}

// hidePlatformSubjects leaves the platform's subjects out of the list of
// subjects; customers' clients never need them.
func (g *Gateway) hidePlatformSubjects(response *http.Response) error {
	// The request is the one to the registry, under the upstream's path.
	request := response.Request
	path := strings.TrimPrefix(request.URL.Path, strings.TrimSuffix(g.config.Upstream.Path, "/"))
	if request.Method != http.MethodGet || strings.Trim(path, "/") != "subjects" || response.StatusCode != http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBody))
	_ = response.Body.Close()
	if err != nil {
		return err
	}
	var subjects []string
	if err := json.Unmarshal(body, &subjects); err != nil {
		return fmt.Errorf("read the list of subjects: %w", err)
	}
	subjects = slices.DeleteFunc(subjects, func(s string) bool { return strings.HasPrefix(s, platformPrefix) })
	if subjects == nil {
		subjects = []string{}
	}
	body, err = json.Marshal(subjects)
	if err != nil {
		return err
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	response.ContentLength = int64(len(body))
	response.Header.Set("Content-Length", strconv.Itoa(len(body)))
	return nil
}

// servedRoots are the parts of the Confluent-compatible API the gateway
// serves. The registry's native API, and parts customers have no use for,
// such as exporters, stay inside the cluster.
var servedRoots = []string{"subjects", "schemas", "config", "mode", "compatibility", "contexts"}

// servable returns a path's segments, each unescaped (a subject may hold a
// slash, escaped as %2F), or the status the gateway refuses the path with.
// Dot and empty segments, escaped or not, are refused rather than resolved;
// the registry refuses them too, but the rules must not rest on that. One
// trailing slash is served, as the registry serves it.
func servable(u *url.URL) (segments []string, status int) {
	escaped := u.EscapedPath()
	if escaped == "" || escaped == "/" {
		return nil, 0
	}
	for segment := range strings.SplitSeq(strings.TrimSuffix(strings.TrimPrefix(escaped, "/"), "/"), "/") {
		unescaped, err := url.PathUnescape(segment)
		if err != nil || unescaped == "" || unescaped == "." || unescaped == ".." {
			return nil, http.StatusBadRequest
		}
		segments = append(segments, unescaped)
	}
	// Clients list contexts; the registry has none below.
	if !slices.Contains(servedRoots, segments[0]) || segments[0] == "contexts" && len(segments) > 1 {
		return nil, http.StatusNotFound
	}
	return segments, 0
}

// forward sets a path to the segments the gateway's rules see, each escaped
// anew, so that the registry serves the same path: a semicolon, which it
// would take as the start of parameters and drop, stays part of a subject.
func forward(u *url.URL, segments []string) {
	if len(segments) == 0 {
		return
	}
	trailing := ""
	if strings.HasSuffix(u.EscapedPath(), "/") {
		trailing = "/"
	}
	escaped := make([]string, len(segments))
	for i, segment := range segments {
		escaped[i] = url.PathEscape(segment)
	}
	u.Path = "/" + strings.Join(segments, "/") + trailing
	u.RawPath = "/" + strings.Join(escaped, "/") + trailing
}

// clientAddress is the client's IP address, from the connection: the load
// balancer keeps clients' addresses, and headers from clients are not
// trusted.
func clientAddress(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// writeError writes an error in the Confluent API's form.
func writeError(w http.ResponseWriter, status, code int, message string) {
	w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	// Messages name subjects such as <topic>-key, which clients show as is.
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(map[string]any{"error_code": code, "message": message})
}

// Limiter counts failed attempts per client address, and refuses a client
// that failed max times within window until the window has passed. It keeps
// at most maxClients addresses; beyond them, every new client is refused, so
// that many addresses cannot exhaust its memory.
type Limiter struct {
	max    int
	window time.Duration
	now    func() time.Time

	mu       sync.Mutex
	failures map[string][]time.Time
}

// maxClients caps the addresses a Limiter remembers.
const maxClients = 100_000

// NewLimiter returns a Limiter.
func NewLimiter(maxFailures int, window time.Duration, now func() time.Time) *Limiter {
	return &Limiter{max: maxFailures, window: window, now: now, failures: map[string][]time.Time{}}
}

// Allowed reports whether a client may try.
func (l *Limiter) Allowed(client string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.forget(client)
	return len(l.failures[client]) < l.max
}

// Fail records a failed attempt of a client.
func (l *Limiter) Fail(client string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, known := l.failures[client]; !known && len(l.failures) >= maxClients {
		l.prune()
		if len(l.failures) >= maxClients {
			return
		}
	}
	l.failures[client] = append(l.failures[client], l.now())
}

// forget drops a client's failures older than the window.
func (l *Limiter) forget(client string) {
	recent := slices.DeleteFunc(l.failures[client], func(t time.Time) bool { return l.now().Sub(t) >= l.window })
	if len(recent) == 0 {
		delete(l.failures, client)
		return
	}
	l.failures[client] = recent
}

// prune forgets the failures older than the window of every client.
func (l *Limiter) prune() {
	for client := range l.failures {
		l.forget(client)
	}
}
