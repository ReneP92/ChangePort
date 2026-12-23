// Package console is the Changeport console's server: the API of
// api/openapi.yaml behind Clerk sign-in, and the web app.
package console

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/mail"
	"net/netip"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/clerk/clerk-sdk-go/v2/jwks"
	openapi_types "github.com/oapi-codegen/runtime/types"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/clusters"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/customsource"
	"github.com/ReneP92/changeport/internal/events"
	email "github.com/ReneP92/changeport/internal/mail"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/schemaregistry"
	"github.com/ReneP92/changeport/internal/tail"
	"github.com/ReneP92/changeport/internal/topics"
)

// Config is the console's Clerk configuration. Without all of it the
// console fails closed: every API route answers 503.
type Config struct {
	PublishableKey string
	SecretKey      string
	// StaffOrganizationID is the Clerk organization of Changeport's
	// operators.
	StaffOrganizationID string
	// Origins are the console's origins, such as http://localhost:8088:
	// the authorized parties session tokens must name. The first is where
	// email links lead.
	Origins []string
	// OperatorEmails are who is emailed about new trial requests; without
	// any, nobody is.
	OperatorEmails []string
	// SupportEmail is where customers contact Changeport's support, which
	// the console's help menu offers; without it, it offers no address.
	SupportEmail string
	// DocsURL is where the customer docs are, such as
	// https://changeport.io/docs, which the console links diagnoses, alerts
	// and warnings to; without it, it links none.
	DocsURL string
	// DiagnosisWindow is how far back the diagnoses look; 15 minutes
	// unless set.
	DiagnosisWindow time.Duration
	// MaxEnvironments is the most environments an organization's admins
	// may have, each a cluster; DefaultMaxEnvironments unless set.
	// Operators add beyond it.
	MaxEnvironments int
}

// DefaultMaxEnvironments is the most environments an organization's admins
// may have unless the configuration says otherwise.
const DefaultMaxEnvironments = 5

// diagnosisWindow is the configured window, or metrics.DefaultWindow.
func (c Config) diagnosisWindow() time.Duration {
	if c.DiagnosisWindow > 0 {
		return c.DiagnosisWindow
	}
	return metrics.DefaultWindow
}

// maxEnvironments is the configured limit, or DefaultMaxEnvironments.
func (c Config) maxEnvironments() int {
	if c.MaxEnvironments > 0 {
		return c.MaxEnvironments
	}
	return DefaultMaxEnvironments
}

// missing lists the settings the configuration lacks.
func (c Config) missing() []string {
	var missing []string
	if c.PublishableKey == "" {
		missing = append(missing, "the Clerk publishable key")
	}
	if c.SecretKey == "" {
		missing = append(missing, "the Clerk secret key")
	}
	if c.StaffOrganizationID == "" {
		missing = append(missing, "the staff organization ID")
	}
	if len(c.Origins) == 0 {
		missing = append(missing, "the console's origins")
	}
	return missing
}

// Server serves the console.
type Server struct {
	config        Config
	auth          *authenticator
	customers     Customers
	organizations Organizations
	trialRequests TrialRequests
	mail          Mail
	clusters      Clusters
	metrics       Metrics
	sources       Sources
	customSources CustomSources
	subjects      customsource.Registry
	databases     Databases
	destinations  Destinations
	// keyWait is how long creating a destination waits for its key.
	keyWait       time.Duration
	alerts        Alerts
	alertSettings AlertSettingsStore
	receivers     Receivers
	// alertPoll is how often alert streams ask for the alerts.
	alertPoll time.Duration
	// events reads the timeline, recorder keeps the changes users make
	// through the console for it, and userNames names them.
	events    Events
	recorder  EventRecorder
	userNames *userNames
	// users looks users up; userNames caches its names.
	users Users
	// messages reads topics for their tails, tails counts the tails each
	// customer runs, and registries are the customers' schema registries,
	// which registryURL addresses in tests.
	messages     Messages
	tails        *tails
	registriesMu sync.Mutex
	registries   map[string]*tail.Registry
	registryURL  func(customerID string) string
	// egress are the addresses Changeport connects to customers' databases
	// from, which they allowlist.
	egress []string
	// egressNetworks are the egress addresses as a destination's network
	// policy allows them, none if they are not all IPv4 addresses.
	egressNetworks []netip.Prefix
	ui             fs.FS
	logger         *slog.Logger
	// producerMemory keeps the producers of each customer as the
	// diagnoses last saw them.
	producerMemory *producerMemory
	// csp is the Content-Security-Policy of the web app's pages.
	csp string
	// diagnoses keeps each environment's last diagnoses for a moment, and
	// health the levels WatchHealth last recorded.
	diagnoses diagnosisCache
	health    *healthMonitor
	// fleet keeps the operators' last fleet view for a moment.
	fleet fleetCache
}

// Options holds what New needs besides the configuration.
type Options struct {
	Customers Customers
	// Organizations manages customers' Clerk organizations; the default
	// calls Clerk's Backend API with the secret key.
	Organizations Organizations
	// TrialRequests keeps the requests for trials that operators decide on.
	TrialRequests TrialRequests
	// Mail sends email about trials (internal/mail); the default is off.
	Mail Mail
	// Clusters and Metrics read the customers' clusters and their metrics.
	Clusters Clusters
	Metrics  Metrics
	// Sources keeps the customers' Postgres CDC sources, and Databases
	// checks their databases. CustomSources keeps their custom sources, and
	// Subjects reads their schema registries' subjects, for the rules of
	// custom sources' topics; the default asks each registry's Service in
	// the customer's namespace, or RegistryURL's address.
	Sources       Sources
	Databases     Databases
	CustomSources CustomSources
	Subjects      customsource.Registry
	// Destinations keeps the customers' Snowflake destinations, and
	// KeyWait is how long creating one waits for the destination
	// controller to generate its key; the default is 10 seconds.
	Destinations Destinations
	KeyWait      time.Duration
	// Alerts reads the customers' active alerts, AlertSettings keeps their
	// settings, and Receivers checks where they send them.
	Alerts        Alerts
	AlertSettings AlertSettingsStore
	Receivers     Receivers
	// AlertPoll is how often alert streams ask for the alerts; the default
	// is every 5 seconds.
	AlertPoll time.Duration
	// Events reads the change timeline, and Recorder keeps the changes users
	// make through the console for it (docs/timeline.md).
	Events   Events
	Recorder EventRecorder
	// Users looks users up, for the timeline and trial requests; the
	// default asks Clerk's Backend API with the secret key.
	Users Users
	// Messages reads topics' messages for their tails (docs/console.md).
	Messages Messages
	// RegistryURL addresses a customer's schema registry, for the tail's
	// decoding; the default is its Service in the customer's namespace.
	RegistryURL func(customerID string) string
	// EgressAddresses are the addresses Changeport connects to customers'
	// databases from.
	EgressAddresses []string
	// UI is the built web app, with index.html at its root.
	UI     fs.FS
	Logger *slog.Logger
	// Keys fetches Clerk's signing keys; the default asks Clerk's Backend
	// API with the secret key.
	Keys KeySource
	// Clock replaces the time for verifying tokens, in tests.
	Clock clerk.Clock
}

// New returns a console server. An incomplete configuration is not an
// error: the console then serves the web app and refuses every API call.
func New(config Config, options Options) (*Server, error) {
	s := &Server{
		config:         config,
		customers:      options.Customers,
		organizations:  options.Organizations,
		trialRequests:  options.TrialRequests,
		mail:           cmp.Or[Mail](options.Mail, &email.Mailer{Logger: options.Logger}),
		clusters:       options.Clusters,
		metrics:        options.Metrics,
		sources:        options.Sources,
		customSources:  options.CustomSources,
		subjects:       options.Subjects,
		databases:      options.Databases,
		destinations:   options.Destinations,
		keyWait:        options.KeyWait,
		alerts:         options.Alerts,
		alertSettings:  options.AlertSettings,
		receivers:      options.Receivers,
		alertPoll:      cmp.Or(options.AlertPoll, 5*time.Second),
		events:         options.Events,
		recorder:       options.Recorder,
		userNames:      &userNames{users: options.Users, names: map[string]cachedName{}},
		messages:       options.Messages,
		tails:          &tails{running: map[string]int{}},
		diagnoses:      diagnosisCache{entries: map[string]diagnosisEntry{}},
		health:         &healthMonitor{},
		producerMemory: newProducerMemory(),
		registries:     map[string]*tail.Registry{},
		registryURL:    options.RegistryURL,
		egress:         options.EgressAddresses,
		ui:             options.UI,
		logger:         options.Logger,
	}
	if s.subjects == nil {
		registry := &schemaregistry.Client{}
		if options.RegistryURL != nil {
			registry.URL = func(namespace string) string { return options.RegistryURL(schemaregistry.CustomerID(namespace)) }
		}
		s.subjects = registry
	}
	networks, err := egressPrefixes(s.egress)
	switch {
	case err != nil:
		s.logger.Error("the console's egress addresses are not addresses, so destinations get no setup SQL", "egress", s.egress, "error", err.Error())
	case len(networks) == 0:
		s.logger.Warn("the console has no egress addresses, so destinations get no setup SQL")
	default:
		s.egressNetworks = networks
	}
	if missing := config.missing(); len(missing) > 0 {
		s.logger.Warn("the console is not configured and refuses every API call", "missing", strings.Join(missing, ", "))
		s.csp = contentSecurityPolicy("", inlineScripts(s.ui))
		return s, nil
	}
	frontendAPI, err := FrontendAPI(config.PublishableKey)
	if err != nil {
		return nil, err
	}
	keys := options.Keys
	if keys == nil {
		keys = clerkKeys(config.SecretKey)
	}
	if s.userNames.users == nil {
		s.userNames.users = NewClerkUsers(config.SecretKey)
	}
	s.users = s.userNames.users
	if s.organizations == nil {
		// Invitations lead to the console's first origin.
		s.organizations = NewClerkOrganizations(config.SecretKey, config.Origins[0])
	}
	s.auth = &authenticator{
		keys:    &keySet{fetch: keys, now: time.Now, logger: options.Logger},
		issuer:  "https://" + frontendAPI,
		origins: config.Origins,
		clock:   options.Clock,
	}
	s.csp = contentSecurityPolicy(frontendAPI, inlineScripts(s.ui))
	return s, nil
}

// WarmUp fetches Clerk's signing keys before the first request needs them,
// retrying until it has them or ctx is done.
func (s *Server) WarmUp(ctx context.Context) {
	if s.auth != nil {
		s.auth.keys.warm(ctx)
	}
}

// clerkKeys fetches the signing keys from Clerk's Backend API.
func clerkKeys(secretKey string) KeySource {
	client := jwks.NewClient(&clerk.ClientConfig{BackendConfig: clerk.BackendConfig{Key: &secretKey}})
	return func(ctx context.Context) ([]*clerk.JSONWebKey, error) {
		set, err := client.Get(ctx, &jwks.GetParams{})
		if err != nil {
			return nil, err
		}
		return set.Keys, nil
	}
}

// contentSecurityPolicy allows the web app's own files and, with a Clerk
// Frontend API, what Clerk's sign-in components load: its script and API,
// its bot protection (a script, and probes of its servers on several ports),
// user images and the Cloudflare bot check. Of inline scripts, it allows
// only index.html's own, by their hashes.
func contentSecurityPolicy(frontendAPI string, inline []string) string {
	scripts, connections := []string{"'self'"}, []string{"'self'"}
	if frontendAPI != "" {
		scripts = append(scripts, "https://"+frontendAPI, "https://cdn.protect.clerk.com")
		connections = append(connections, "https://"+frontendAPI, "https://*.protect.clerk.com:*")
	}
	scripts = append(scripts, "https://challenges.cloudflare.com")
	for _, hash := range inline {
		scripts = append(scripts, "'"+hash+"'")
	}
	return strings.Join([]string{
		"default-src 'self'",
		"script-src " + strings.Join(scripts, " "),
		"connect-src " + strings.Join(connections, " "),
		"img-src 'self' data: https://img.clerk.com",
		"style-src 'self' 'unsafe-inline'",
		"frame-src https://challenges.cloudflare.com",
		"worker-src 'self' blob:",
		"form-action 'self'",
		"frame-ancestors 'none'",
		"base-uri 'self'",
		"object-src 'none'",
	}, "; ")
}

// Handler returns the console's HTTP handler.
func (s *Server) Handler() http.Handler {
	routes := http.NewServeMux()
	routes.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	routes.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	apiRoutes := http.NewServeMux()
	apiRoutes.HandleFunc("/api/", func(w http.ResponseWriter, _ *http.Request) {
		writeProblem(w, http.StatusNotFound, "No such API route", "")
	})
	strict := api.NewStrictHandlerWithOptions(s, nil, api.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			writeProblem(w, http.StatusBadRequest, "Bad request", err.Error())
		},
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				// The client went away; there is nobody to answer.
				s.logger.Debug("API request abandoned", "method", r.Method, "path", r.URL.Path, "error", err)
				return
			}
			s.logger.Error("API request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			writeProblem(w, http.StatusInternalServerError, "Something went wrong", "")
		},
	})
	api.HandlerWithOptions(strict, api.StdHTTPServerOptions{
		BaseRouter: apiRoutes,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, err error) {
			writeProblem(w, http.StatusBadRequest, "Bad request", err.Error())
		},
	})
	routes.Handle("/api/", s.authenticate(apiRoutes))
	routes.Handle("/", s.serveUI())
	return securityHeaders(routes)
}

// authenticate refuses every API call while the console is not configured,
// and every call but GET /api/config without a valid session token.
func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.auth == nil {
			writeProblem(w, http.StatusServiceUnavailable, "The console is not configured", "It has no Clerk configuration, so it refuses every request.")
			return
		}
		if r.URL.Path == "/api/config" {
			next.ServeHTTP(w, r)
			return
		}
		principal, err := s.auth.authenticate(r)
		if err != nil {
			s.logger.Debug("refused a request", "path", r.URL.Path, "error", err)
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeProblem(w, http.StatusUnauthorized, "Sign in first", "")
			return
		}
		ctx := context.WithValue(r.Context(), principalKey{}, principal)
		ctx = context.WithValue(ctx, environmentKey{}, r.Header.Get(EnvironmentHeader))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// EnvironmentHeader names the environment a customer route acts on, as the
// web app sends it from its URL: an organization has a customer, and a
// cluster, per environment. Without it, a route acts on the organization's
// default environment, production unless it has none.
const EnvironmentHeader = "Changeport-Environment"

type environmentKey struct{}

// requestedEnvironment is the environment the request names, or "".
func requestedEnvironment(ctx context.Context) string {
	environment, _ := ctx.Value(environmentKey{}).(string)
	return environment
}

// securityHeaders sets the headers every response carries.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
		next.ServeHTTP(w, r)
	})
}

// serveUI serves the web app's files, and index.html for every other path,
// so that the app's own routes load it. Hashed assets are cached for good;
// index.html never, so a new release shows at once.
func (s *Server) serveUI() http.Handler {
	files := http.FileServerFS(s.ui)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		name := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if name != "" && name != "index.html" {
			if info, err := fs.Stat(s.ui, name); err == nil && !info.IsDir() {
				if strings.HasPrefix(name, "assets/") {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				}
				files.ServeHTTP(w, r)
				return
			}
		}
		index, err := fs.ReadFile(s.ui, "index.html")
		if err != nil {
			http.Error(w, "the web app is not built into this console; run just web-dev", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Content-Security-Policy", s.csp)
		_, _ = w.Write(index)
	})
}

// inlineScript is an inline script in index.html: a bare script tag, as
// the one that applies the viewer's theme before the page draws.
var inlineScript = regexp.MustCompile(`(?s)<script>(.*?)</script>`)

// inlineScripts returns the CSP hashes of index.html's inline scripts.
func inlineScripts(ui fs.FS) []string {
	if ui == nil {
		return nil
	}
	index, err := fs.ReadFile(ui, "index.html")
	if err != nil {
		return nil
	}
	var hashes []string
	for _, match := range inlineScript.FindAllSubmatch(index, -1) {
		sum := sha256.Sum256(match[1])
		hashes = append(hashes, "sha256-"+base64.StdEncoding.EncodeToString(sum[:]))
	}
	return hashes
}

func writeProblem(w http.ResponseWriter, status int, title, detail string) {
	problem := api.Problem{Status: status, Title: title}
	if detail != "" {
		problem.Detail = &detail
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem)
}

func problem(status int, title, detail string) api.Problem {
	p := api.Problem{Status: status, Title: title}
	if detail != "" {
		p.Detail = &detail
	}
	return p
}

var _ api.StrictServerInterface = (*Server)(nil)

// GetConfig implements api.StrictServerInterface.
func (s *Server) GetConfig(context.Context, api.GetConfigRequestObject) (api.GetConfigResponseObject, error) {
	config := api.GetConfig200JSONResponse{ClerkPublishableKey: s.config.PublishableKey}
	if s.config.SupportEmail != "" {
		config.SupportEmail = ptr.To(openapi_types.Email(s.config.SupportEmail))
	}
	if s.config.DocsURL != "" {
		config.DocsUrl = ptr.To(strings.TrimSuffix(s.config.DocsURL, "/"))
	}
	return config, nil
}

// GetMe implements api.StrictServerInterface.
func (s *Server) GetMe(ctx context.Context, _ api.GetMeRequestObject) (api.GetMeResponseObject, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	me := api.GetMe200JSONResponse{UserID: principal.UserID, Access: api.MeAccessNone}
	if principal.OrganizationID != "" {
		me.OrganizationID = ptr.To(principal.OrganizationID)
		me.Admin = ptr.To(principal.Admin())
		if s.operator(principal) {
			me.Access = api.MeAccessOperator
			return me, nil
		}
	}
	// A person belongs to one organization: one who ended up in several,
	// such as by accepting a second invitation, sees nothing until support
	// sorts it out.
	memberships, err := s.organizations.Memberships(ctx, principal.UserID)
	if err != nil {
		return nil, err
	}
	if len(memberships) > 1 {
		me.Access = api.MeAccessSeveral
		return me, nil
	}
	if principal.OrganizationID == "" {
		return me, nil
	}
	customers, err := s.customers.ByOrganization(ctx, principal.OrganizationID)
	if err != nil {
		return nil, err
	}
	if len(customers) > 0 {
		me.Access = api.MeAccessCustomer
		// The default environment's, for clients from before environments.
		me.CustomerID = ptr.To(customers[0].Name)
		// The environments to switch between: not those being removed,
		// unless all are, as when a trial ends, whose page says so.
		live := slices.ContainsFunc(customers, func(c v1alpha1.Customer) bool { return c.DeletionTimestamp.IsZero() })
		environments := make([]api.Environment, 0, len(customers))
		for i := range customers {
			if !live || customers[i].DeletionTimestamp.IsZero() {
				environment := toEnvironment(&customers[i])
				environment.Default = len(environments) == 0
				environments = append(environments, environment)
			}
		}
		me.Environments = &environments
	}
	return me, nil
}

// GetCustomer implements api.StrictServerInterface.
func (s *Server) GetCustomer(ctx context.Context, _ api.GetCustomerRequestObject) (api.GetCustomerResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.GetCustomer403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetCustomer404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	return api.GetCustomer200JSONResponse(toAPI(customer)), nil
}

// ListCustomers implements api.StrictServerInterface.
func (s *Server) ListCustomers(ctx context.Context, _ api.ListCustomersRequestObject) (api.ListCustomersResponseObject, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !s.operator(principal) {
		return api.ListCustomers403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(operatorsOnly)}, nil
	}
	customers, err := s.customers.List(ctx)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(customers, func(a, b v1alpha1.Customer) int { return cmp.Compare(a.Name, b.Name) })
	list := api.ListCustomers200JSONResponse{Customers: make([]api.Customer, 0, len(customers))}
	for i := range customers {
		list.Customers = append(list.Customers, toAPI(&customers[i]))
	}
	return list, nil
}

// GetOperatorCustomer implements api.StrictServerInterface.
func (s *Server) GetOperatorCustomer(ctx context.Context, request api.GetOperatorCustomerRequestObject) (api.GetOperatorCustomerResponseObject, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !s.operator(principal) {
		return api.GetOperatorCustomer403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(operatorsOnly)}, nil
	}
	var customer *v1alpha1.Customer
	if provisioning.ValidateCustomerID(request.CustomerID) == nil {
		if customer, err = s.customers.Get(ctx, request.CustomerID); err != nil {
			return nil, err
		}
	}
	if customer == nil {
		return api.GetOperatorCustomer404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchCustomer(request.CustomerID))}, nil
	}
	return api.GetOperatorCustomer200JSONResponse(toAPI(customer)), nil
}

// ProvisionCustomer implements api.StrictServerInterface: it creates the
// customer's Clerk organization, invites its first admin if asked, and
// creates the customer, undoing the organization if a later step fails.
func (s *Server) ProvisionCustomer(ctx context.Context, request api.ProvisionCustomerRequestObject) (api.ProvisionCustomerResponseObject, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !s.operator(principal) {
		return api.ProvisionCustomer403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(operatorsOnly)}, nil
	}
	invalid := func(field, detail string) api.ProvisionCustomerResponseObject {
		p := problem(http.StatusBadRequest, "Invalid customer", detail)
		p.Field = &field
		return api.ProvisionCustomer400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}
	}
	body := request.Body
	displayName := strings.TrimSpace(body.DisplayName)
	email := ""
	if body.InviteEmail != nil {
		email = strings.TrimSpace(*body.InviteEmail)
	}
	switch {
	case displayName == "" || len(displayName) > maxDisplayNameLength:
		return invalid("displayName", fmt.Sprintf("Name the customer in 1 to %d characters.", maxDisplayNameLength)), nil
	case !validProfile(string(body.Profile)):
		return invalid("profile", "Choose dev, dev-ha or production."), nil
	case email != "" && !validEmail(email):
		return invalid("inviteEmail", "Enter an email address, such as ada@example.com, or leave it empty."), nil
	}
	environment := v1alpha1.DefaultEnvironment
	if body.Environment != nil && strings.TrimSpace(*body.Environment) != "" {
		environment = strings.TrimSpace(*body.Environment)
		if !validEnvironment(environment) {
			return invalid("environment", environmentRule), nil
		}
	}
	// A person belongs to one organization, so the admin to invite belongs,
	// and is invited, to none yet.
	if email != "" {
		claimed, err := s.organizations.Claimed(ctx, email)
		if err != nil {
			return nil, err
		}
		if len(claimed) > 0 {
			return invalid("inviteEmail", email+" belongs, or is invited, to an organization already, and a person belongs to one. Invite another address, or leave it empty."), nil
		}
	}

	customer := &v1alpha1.Customer{
		Spec: v1alpha1.CustomerSpec{
			DisplayName:        displayName,
			Environment:        environment,
			Profile:            string(body.Profile),
			DeletionProtection: body.DeletionProtection,
		},
	}
	_, err = s.provision(ctx, customer, "", func(organizationID string) error {
		if email == "" {
			return nil
		}
		return s.organizations.Invite(ctx, organizationID, email, adminRole)
	})
	if errors.Is(err, ErrInvitationRefused) {
		return invalid("inviteEmail", err.Error()), nil
	}
	if err != nil {
		return nil, err
	}
	s.audit(ctx, principal, customer.Name, "customer provisioned", "display_name", displayName, "profile", customer.Spec.Profile,
		"customer_organization", customer.Spec.ClerkOrganizationID, "deletion_protection", customer.Spec.DeletionProtection, "invited", email != "")
	return api.ProvisionCustomer201JSONResponse(toAPI(customer)), nil
}

// provision creates a Clerk organization named after the customer, or
// takes organizationID's, lets admit give it its first admin, and creates
// the customer with a new ID, filling in customer's name and organization.
// When a step fails, it deletes an organization it created again and
// returns the error. On success, it returns undo, which deletes the
// customer, and the organization if it created it, for a caller whose own
// later step fails.
func (s *Server) provision(ctx context.Context, customer *v1alpha1.Customer, organizationID string, admit func(organizationID string) error) (undo func(), err error) {
	// Undoes even when the request is gone.
	background := context.WithoutCancel(ctx)
	deleteOrganization := func() {}
	if organizationID == "" {
		organizationID, err = s.organizations.Create(ctx, customer.Spec.DisplayName)
		if err != nil {
			return nil, err
		}
		created := organizationID
		deleteOrganization = func() {
			if err := s.organizations.Delete(background, created); err != nil {
				s.logger.ErrorContext(ctx, "could not delete the organization of a failed provisioning", "organization", created, "error", err)
			}
		}
	}
	if err := admit(organizationID); err != nil {
		deleteOrganization()
		return nil, err
	}
	customer.Spec.ClerkOrganizationID = organizationID
	// The controller keeps the label in sync; set now, the organization's
	// members find their customer at once.
	customer.Labels = map[string]string{v1alpha1.ClerkOrganizationLabel: organizationID}
	for attempt := 0; ; attempt++ {
		customer.Name, err = newID("c-")
		if err == nil {
			err = s.customers.Create(ctx, customer)
		}
		if !errors.Is(err, ErrCustomerExists) || attempt == 4 {
			break
		}
	}
	if err != nil {
		deleteOrganization()
		return nil, err
	}
	return func() {
		if err := s.customers.Delete(background, customer.Name); err != nil {
			s.logger.ErrorContext(ctx, "could not delete the customer of a failed provisioning", "customer", customer.Name, "error", err)
		}
		deleteOrganization()
	}, nil
}

// DeprovisionCustomer implements api.StrictServerInterface. The customer's
// Clerk organization is kept, no longer linked to a cluster.
func (s *Server) DeprovisionCustomer(ctx context.Context, request api.DeprovisionCustomerRequestObject) (api.DeprovisionCustomerResponseObject, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !s.operator(principal) {
		return api.DeprovisionCustomer403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(operatorsOnly)}, nil
	}
	customer, err := s.customers.Get(ctx, request.CustomerID)
	if err != nil {
		return nil, err
	}
	if customer == nil {
		return api.DeprovisionCustomer404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchCustomer(request.CustomerID))}, nil
	}
	if customer.Spec.DeletionProtection {
		return api.DeprovisionCustomer409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict,
			"Deletion protection is on", fmt.Sprintf("Customer %[1]s is protected; an operator turns protection off first with provisioner unprotect -customer %[1]s -confirm %[1]s.", customer.Name)))}, nil
	}
	id, organizationID := customer.Name, customer.Spec.ClerkOrganizationID
	err = s.customers.Delete(ctx, id)
	if errors.Is(err, ErrNoSuchCustomer) {
		return api.DeprovisionCustomer404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchCustomer(id))}, nil
	}
	if err != nil {
		return nil, err
	}
	s.audit(ctx, principal, id, "customer deprovisioned", "customer_organization", organizationID)
	return api.DeprovisionCustomer204Response{}, nil
}

// maxDisplayNameLength is the Customer resource's limit.
const maxDisplayNameLength = 100

func validProfile(name string) bool {
	_, err := provisioning.ProfileByName(name)
	return err == nil
}

// validEmail reports whether s is a bare email address, such as
// ada@example.com, without a name.
func validEmail(s string) bool {
	address, err := mail.ParseAddress(s)
	return err == nil && address.Address == s && address.Name == ""
}

// idAlphabet leaves out letters and digits that look alike, such as l and 1,
// so that people can read IDs out.
const idAlphabet = "abcdefghijkmnpqrstuvwxyz23456789"

// newID returns a new opaque ID after prefix, such as c-7f3k2q for a
// customer or tr-7f3k2q for a trial request: about a billion possibilities,
// so that collisions are rare and retried.
func newID(prefix string) (string, error) {
	random := make([]byte, 6)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	id := []byte(prefix)
	for _, b := range random {
		id = append(id, idAlphabet[int(b)%len(idAlphabet)])
	}
	return string(id), nil
}

func noSuchCustomer(id string) api.Problem {
	return problem(http.StatusNotFound, "No such customer", fmt.Sprintf("There is no customer %s.", id))
}

var operatorsOnly = problem(http.StatusForbidden, "Operators only", "Switch to the Changeport staff organization.")

// operator reports whether the principal acts for the staff organization.
func (s *Server) operator(p Principal) bool {
	return p.OrganizationID != "" && p.OrganizationID == s.config.StaffOrganizationID
}

// mustPrincipal returns the request's principal. Every route but
// GET /api/config is behind authentication, so a missing one is a bug.
func mustPrincipal(ctx context.Context) (Principal, error) {
	p, ok := principalFrom(ctx)
	if !ok {
		return Principal{}, errors.New("no principal in an authenticated request")
	}
	return p, nil
}

// conditionTypes are a Customer's conditions in the order its cluster gets
// ready.
var conditionTypes = []string{
	v1alpha1.ConditionCertificateIssued,
	v1alpha1.ConditionKafkaReady,
	v1alpha1.ConditionUsersReady,
	v1alpha1.ConditionAgentAvailable,
	v1alpha1.ConditionReady,
}

// toAPI describes a Customer for the API.
func toAPI(c *v1alpha1.Customer) api.Customer {
	out := api.Customer{
		Id:                 c.Name,
		DisplayName:        c.Spec.DisplayName,
		Environment:        environmentOf(c),
		Profile:            api.CustomerProfile(c.Spec.Profile),
		DeletionProtection: c.Spec.DeletionProtection,
		CreatedAt:          c.CreationTimestamp.UTC(),
		Conditions:         []api.Condition{},
		Status:             api.Status{Reason: v1alpha1.ReasonPending, Message: "Waiting for the provisioning controller"},
	}
	// A customer without an organization, such as one provisioned from the
	// command line, has none to name.
	if c.Spec.ClerkOrganizationID != "" {
		out.OrganizationID = ptr.To(c.Spec.ClerkOrganizationID)
	}
	if c.Status.BootstrapAddress != "" {
		out.BootstrapAddress = ptr.To(c.Status.BootstrapAddress)
	}
	if c.DeletionTimestamp != nil {
		out.Deleting = ptr.To(true)
	}
	if c.Spec.Trial != nil {
		out.Trial = &api.CustomerTrial{EndsAt: c.Spec.Trial.EndsAt.UTC()}
	}
	for _, conditionType := range conditionTypes {
		condition := meta.FindStatusCondition(c.Status.Conditions, conditionType)
		if condition == nil {
			continue
		}
		ready := condition.Status == "True"
		out.Conditions = append(out.Conditions, api.Condition{
			Type:    api.ConditionType(conditionType),
			Ready:   ready,
			Reason:  condition.Reason,
			Message: condition.Message,
			Since:   ptr.To(condition.LastTransitionTime.UTC()),
		})
		if conditionType == v1alpha1.ConditionReady {
			// A condition about an older spec does not describe the cluster
			// until it was provisioned once. Since, no change of its spec
			// changes what it runs: a profile cannot change, and renaming
			// its environment, making it the default, protecting it or
			// changing its trial leave the cluster as it is.
			out.Ready = ready && (condition.ObservedGeneration >= c.Generation || c.Status.ProvisionedAt != nil)
			out.Status = api.Status{Reason: condition.Reason, Message: condition.Message}
		}
	}
	if c.DeletionTimestamp != nil && out.Status.Reason != v1alpha1.ReasonDeprovisioning && out.Status.Reason != v1alpha1.ReasonDeletionProtected {
		// Until the controller sees the deletion, the status still says how
		// the cluster was.
		out.Ready = false
		out.Status = api.Status{Reason: v1alpha1.ReasonDeprovisioning, Message: "Waiting for the provisioning controller to delete the cluster"}
	}
	return out
}

// organizationContext is the caller of an organization-wide route, such as
// the team's or the environments', and its organization's customers, one
// per environment, in environmentOrder: the default first.
type organizationContext struct {
	principal Principal
	customers []v1alpha1.Customer
}

// organizationOf returns the caller's organization for the routes about all
// of it, which ignore the environment header, or the problem why there is
// none to act on.
func (s *Server) organizationOf(ctx context.Context) (*organizationContext, *api.Problem, error) {
	principal, err := mustPrincipal(ctx)
	if err != nil {
		return nil, nil, err
	}
	switch {
	case principal.OrganizationID == "":
		p := problem(http.StatusForbidden, "Choose an organization", "Customers are Clerk organizations; switch to yours to see its cluster.")
		return &organizationContext{principal: principal}, &p, nil
	case s.operator(principal):
		p := problem(http.StatusForbidden, "The staff organization is not a customer", "Operators see customers in the operator console.")
		return &organizationContext{principal: principal}, &p, nil
	}
	customers, err := s.customers.ByOrganization(ctx, principal.OrganizationID)
	if err != nil {
		return nil, nil, err
	}
	return &organizationContext{principal: principal, customers: customers}, nil, nil
}

// customerOf returns the customer of the principal's active organization
// for the customer routes, in the environment the request names, or the
// problem why there is none to act on.
func (s *Server) customerOf(ctx context.Context) (*v1alpha1.Customer, Principal, *api.Problem, error) {
	organization, refused, err := s.organizationOf(ctx)
	if err != nil {
		return nil, Principal{}, nil, err
	}
	if refused != nil {
		return nil, organization.principal, refused, nil
	}
	customer, p := chooseEnvironment(organization.customers, requestedEnvironment(ctx))
	return customer, organization.principal, p, nil
}

// chooseEnvironment returns the customer of the requested environment among
// an organization's, or its default, the first, when none is requested; or
// the problem why there is none.
func chooseEnvironment(customers []v1alpha1.Customer, requested string) (*v1alpha1.Customer, *api.Problem) {
	if len(customers) == 0 {
		p := problem(http.StatusNotFound, "No Kafka cluster yet", "Your organization has no Changeport cluster yet.")
		return nil, &p
	}
	if requested == "" {
		return &customers[0], nil
	}
	for i := range customers {
		if environmentOf(&customers[i]) == requested {
			return &customers[i], nil
		}
	}
	p := problem(http.StatusNotFound, "No such environment", fmt.Sprintf("Your organization has no environment %q.", requested))
	return nil, &p
}

// GetConnection implements api.StrictServerInterface.
func (s *Server) GetConnection(ctx context.Context, _ api.GetConnectionRequestObject) (api.GetConnectionResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetConnection404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetConnection403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	connection := api.GetConnection200JSONResponse{
		Username:         provisioning.AdminUser,
		SecurityProtocol: api.SASLSSL,
		SaslMechanism:    api.SCRAMSHA512,
	}
	if customer.Status.BootstrapAddress != "" {
		connection.BootstrapAddress = ptr.To(customer.Status.BootstrapAddress)
	}
	ca, err := s.clusters.ListenerCA(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	if ca != "" {
		connection.CaCertificate = ptr.To(ca)
	}
	return connection, nil
}

// clientPropertiesDownload is the content of a client.properties, sent as a
// file to save under that name, by which the docs' examples read it.
type clientPropertiesDownload string

// VisitGetClientPropertiesResponse implements api.GetClientPropertiesResponseObject.
func (d clientPropertiesDownload) VisitGetClientPropertiesResponse(w http.ResponseWriter) error {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="client.properties"`)
	// The file holds a user's password.
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, err := w.Write([]byte(d))
	return err
}

// VisitGetSourceClientPropertiesResponse implements api.GetSourceClientPropertiesResponseObject.
func (d clientPropertiesDownload) VisitGetSourceClientPropertiesResponse(w http.ResponseWriter) error {
	return d.VisitGetClientPropertiesResponse(w)
}

// GetClientProperties implements api.StrictServerInterface. Only the
// organization's admins may download the admin user's credentials.
func (s *Server) GetClientProperties(ctx context.Context, _ api.GetClientPropertiesRequestObject) (api.GetClientPropertiesResponseObject, error) {
	customer, principal, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetClientProperties404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetClientProperties403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case !principal.Admin():
		return api.GetClientProperties403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(problem(http.StatusForbidden,
			"Admins only", "Ask an admin of your organization for the cluster's credentials."))}, nil
	case customer.Status.BootstrapAddress == "":
		return api.GetClientProperties409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	}
	jaas, err := s.clusters.AdminCredentials(ctx, customer.Name)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.GetClientProperties409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	ca, err := s.clusters.ListenerCA(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	s.audit(ctx, principal, customer.Name, "credentials downloaded")
	return clientPropertiesDownload(provisioning.ClientPropertiesFile(customer.Name, provisioning.AdminUser, customer.Status.BootstrapAddress, jaas, ca)), nil
}

var notReadyYet = problem(http.StatusConflict, "The cluster is not ready yet", "Try again once it is ready.")

// GetHealth implements api.StrictServerInterface. The partitions' health
// comes from the metrics store and is left out while it has none.
func (s *Server) GetHealth(ctx context.Context, _ api.GetHealthRequestObject) (api.GetHealthResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetHealth404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetHealth403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	brokers, err := s.clusters.Brokers(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	health := api.GetHealth200JSONResponse{Brokers: make([]api.Broker, 0, len(brokers))}
	for _, b := range brokers {
		broker := api.Broker{Name: b.Name, Ready: b.Ready, Restarts: b.Restarts}
		if b.Zone != "" {
			broker.Zone = ptr.To(b.Zone)
		}
		health.Brokers = append(health.Brokers, broker)
	}
	// Kafka's transactions are asked for meanwhile, within their own time.
	transactions := make(chan *api.TransactionsSummary, 1)
	go func() { transactions <- s.transactionsSummary(ctx, customer.Name) }()
	now := time.Now()
	for q, field := range map[metrics.Query]**int{
		metrics.UnderReplicated:   &health.UnderReplicatedPartitions,
		metrics.UnderMinISR:       &health.UnderMinIsrPartitions,
		metrics.OfflinePartitions: &health.OfflinePartitions,
		metrics.ActiveControllers: &health.ActiveControllers,
		metrics.ActiveBrokers:     &health.ActiveBrokers,
		metrics.FencedBrokers:     &health.FencedBrokers,
	} {
		series, err := s.metrics.Instant(ctx, customer.Name, q, metrics.Filter{}, now)
		if err != nil {
			s.logger.Warn("the metrics store did not answer", "query", q, "tenant", customer.Name, "error", err)
			continue
		}
		if len(series) == 1 && len(series[0].Points) == 1 {
			*field = ptr.To(int(series[0].Points[0].Value))
		}
	}
	health.Transactions = <-transactions
	return health, nil
}

// ListTopics implements api.StrictServerInterface. Sizes and throughput
// come from the metrics store and are left out while it has none.
func (s *Server) ListTopics(ctx context.Context, _ api.ListTopicsRequestObject) (api.ListTopicsResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.ListTopics404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ListTopics403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	settings, err := s.clusters.Topics(ctx, customer.Name)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.ListTopics409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	now := time.Now()
	perTopic := map[metrics.Query]map[string]float64{}
	for _, q := range []metrics.Query{metrics.LocalSize, metrics.RemoteSize, metrics.BytesIn, metrics.BytesOut} {
		series, err := s.metrics.Instant(ctx, customer.Name, q, metrics.Filter{}, now)
		if err != nil {
			s.logger.Warn("the metrics store did not answer", "query", q, "tenant", customer.Name, "error", err)
			continue
		}
		perTopic[q] = map[string]float64{}
		for _, one := range series {
			if len(one.Points) == 1 {
				perTopic[q][one.Labels["topic"]] = one.Points[0].Value
			}
		}
	}
	value := func(q metrics.Query, topic string) *float32 {
		if v, ok := perTopic[q][topic]; ok {
			return ptr.To(float32(v))
		}
		return nil
	}
	owned, _, err := s.sourceTopics(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	health := s.healthLevels(ctx, customer.Name)
	list := api.ListTopics200JSONResponse{Topics: make([]api.Topic, 0, len(settings))}
	for _, t := range settings {
		// The platform's own topics, such as Kafka Connect's, are not the
		// customer's to see.
		if topics.Reserved(t.Name) {
			continue
		}
		sources := owned[t.Name]
		if sources == nil {
			sources = []api.TopicSource{}
		}
		list.Topics = append(list.Topics, api.Topic{
			Health:            health.topic(t.Name),
			Sources:           sources,
			Name:              t.Name,
			Partitions:        t.Partitions,
			ReplicationFactor: t.ReplicationFactor,
			Tiered:            t.Tiered,
			CleanupPolicy:     t.CleanupPolicy,
			RetentionMs:       t.RetentionMs,
			LocalBytes:        value(metrics.LocalSize, t.Name),
			RemoteBytes:       value(metrics.RemoteSize, t.Name),
			BytesInPerSecond:  value(metrics.BytesIn, t.Name),
			BytesOutPerSecond: value(metrics.BytesOut, t.Name),
		})
	}
	return list, nil
}

// throughputRanges are the ranges the throughput chart offers, each with a
// step that keeps it to a few hundred points.
var throughputRanges = map[api.TimeRange]time.Duration{
	api.N1h:  time.Minute,
	api.N6h:  5 * time.Minute,
	api.N24h: 15 * time.Minute,
	api.N7d:  time.Hour,
}

var rangeDurations = map[api.TimeRange]time.Duration{
	api.N1h:  time.Hour,
	api.N6h:  6 * time.Hour,
	api.N24h: 24 * time.Hour,
	api.N7d:  7 * 24 * time.Hour,
}

// GetThroughput implements api.StrictServerInterface: the bytes in and out
// per second over all topics, or one.
func (s *Server) GetThroughput(ctx context.Context, request api.GetThroughputRequestObject) (api.GetThroughputResponseObject, error) {
	window, step, start, end, ok := timeRange(request.Params.Range)
	if !ok {
		return api.GetThroughput400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(unknownRange)}, nil
	}
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetThroughput404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetThroughput403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	throughput := api.GetThroughput200JSONResponse{Range: string(window), StepSeconds: int(step.Seconds())}
	filter := metrics.Filter{Topic: ptr.Deref(request.Params.Topic, "")}
	for q, field := range map[metrics.Query]*[]api.Point{metrics.BytesIn: &throughput.BytesIn, metrics.BytesOut: &throughput.BytesOut} {
		series, err := s.metrics.Range(ctx, customer.Name, q, filter, start, end, step)
		if err != nil {
			return nil, err
		}
		*field = sumSeries(series)
	}
	return throughput, nil
}

// sumSeries adds up per-topic series point by point, into one series in
// time order.
func sumSeries(series []metrics.Series) []api.Point {
	totals := map[time.Time]float64{}
	for _, one := range series {
		for _, point := range one.Points {
			totals[point.Time] += point.Value
		}
	}
	points := make([]api.Point, 0, len(totals))
	for t, v := range totals {
		points = append(points, api.Point{Time: t.UTC(), Value: float32(v)})
	}
	slices.SortFunc(points, func(a, b api.Point) int { return a.Time.Compare(b.Time) })
	return points
}

// lagHistory is how far back the consumer groups' lag charts go, and their
// step.
const (
	lagHistory     = time.Hour
	lagHistoryStep = time.Minute
)

// groupTopic is a consumer group reading a topic: one row of lag.
type groupTopic struct{ group, topic string }

func groupTopicOf(series metrics.Series) groupTopic {
	return groupTopic{group: series.Labels["consumer_group"], topic: series.Labels["topic"]}
}

// ListConsumerGroups implements api.StrictServerInterface.
func (s *Server) ListConsumerGroups(ctx context.Context, _ api.ListConsumerGroupsRequestObject) (api.ListConsumerGroupsResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.ListConsumerGroups404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ListConsumerGroups403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	now := time.Now()
	latest := map[metrics.Query]map[groupTopic]float64{}
	for _, q := range []metrics.Query{metrics.LagSeconds, metrics.LagMessages, metrics.LagCapped} {
		series, err := s.metrics.Instant(ctx, customer.Name, q, metrics.Filter{}, now)
		if err != nil {
			return nil, err
		}
		latest[q] = map[groupTopic]float64{}
		for _, one := range series {
			if len(one.Points) == 1 {
				latest[q][groupTopicOf(one)] = one.Points[0].Value
			}
		}
	}
	end := now.Truncate(lagHistoryStep)
	history, err := s.metrics.Range(ctx, customer.Name, metrics.LagSeconds, metrics.Filter{}, end.Add(-lagHistory), end, lagHistoryStep)
	if err != nil {
		return nil, err
	}
	histories := map[groupTopic][]api.Point{}
	for _, one := range history {
		points := make([]api.Point, 0, len(one.Points))
		for _, point := range one.Points {
			points = append(points, api.Point{Time: point.Time.UTC(), Value: float32(point.Value)})
		}
		histories[groupTopicOf(one)] = points
	}

	// A row for every group and topic the agent measures now; the history
	// of groups that are gone is left out.
	list := api.ListConsumerGroups200JSONResponse{Groups: []api.ConsumerGroupLag{}}
	for key, seconds := range latest[metrics.LagSeconds] {
		messages, ok := latest[metrics.LagMessages][key]
		if !ok || platformGroup(key.group) || topics.Reserved(key.topic) {
			continue
		}
		points := histories[key]
		if points == nil {
			points = []api.Point{}
		}
		list.Groups = append(list.Groups, api.ConsumerGroupLag{
			Group:       key.group,
			Topic:       key.topic,
			LagSeconds:  float32(seconds),
			LagMessages: int64(messages),
			Capped:      latest[metrics.LagCapped][key] == 1,
			History:     points,
		})
	}
	slices.SortFunc(list.Groups, func(a, b api.ConsumerGroupLag) int {
		return cmp.Or(
			cmp.Compare(b.LagSeconds, a.LagSeconds),
			cmp.Compare(b.LagMessages, a.LagMessages),
			strings.Compare(a.Group, b.Group),
			strings.Compare(a.Topic, b.Topic),
		)
	})
	health := s.healthLevels(ctx, customer.Name)
	for i := range list.Groups {
		list.Groups[i].Health = health.group(list.Groups[i].Group)
	}
	return list, nil
}

// topicPolicy returns the topic guardrails of a customer's cluster.
func topicPolicy(customer *v1alpha1.Customer) (topics.Policy, error) {
	profile, err := provisioning.ProfileByName(customer.Spec.Profile)
	if err != nil {
		return topics.Policy{}, err
	}
	return topics.ForProfile(profile)
}

// GetTopicPolicy implements api.StrictServerInterface.
func (s *Server) GetTopicPolicy(ctx context.Context, _ api.GetTopicPolicyRequestObject) (api.GetTopicPolicyResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetTopicPolicy404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetTopicPolicy403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	policy, err := topicPolicy(customer)
	if err != nil {
		return nil, err
	}
	response := api.GetTopicPolicy200JSONResponse{
		MaxNameLength:      topics.MaxNameLength,
		ReservedPrefixes:   topics.ReservedPrefixes,
		Partitions:         api.PartitionRange{Min: 1, Max: policy.MaxPartitions, Default: topics.DefaultPartitions},
		ReplicationFactor:  policy.ReplicationFactor,
		DefaultRetentionMs: topics.DefaultRetention.Milliseconds(),
		CleanupPolicies: []api.CleanupPolicyOption{
			{Name: api.CleanupPolicyOptionNameDelete, Tiered: true},
			{Name: api.CleanupPolicyOptionNameCompact, Tiered: false},
		},
	}
	for _, preset := range topics.RetentionPresets {
		response.RetentionPresets = append(response.RetentionPresets, api.RetentionPreset{Label: preset.Label, Ms: preset.Duration.Milliseconds()})
	}
	return response, nil
}

var adminsOnly = problem(http.StatusForbidden, "Admins only", "Ask an admin of your organization to change topics.")

// CreateTopic implements api.StrictServerInterface: organization admins
// create topics within the guardrails, and every creation is audited.
func (s *Server) CreateTopic(ctx context.Context, request api.CreateTopicRequestObject) (api.CreateTopicResponseObject, error) {
	customer, principal, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.CreateTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.CreateTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case !principal.Admin():
		return api.CreateTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(adminsOnly)}, nil
	case request.Body == nil:
		return api.CreateTopic400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(problem(http.StatusBadRequest, "Describe the topic", ""))}, nil
	}
	policy, err := topicPolicy(customer)
	if err != nil {
		return nil, err
	}
	load, err := s.clusters.Load(ctx, customer.Name)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.CreateTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	body := *request.Body
	_, sources, err := s.sourceTopics(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	for _, source := range sources {
		if strings.HasPrefix(body.Name, source.Name+".") {
			p := problem(http.StatusBadRequest, "The topic breaks a guardrail",
				fmt.Sprintf("Names starting with %s. belong to the Postgres source %s.", source.Name, source.Name))
			p.Field = ptr.To("name")
			return api.CreateTopic400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
		}
	}
	// A retention that is no duration fails the presets check as zero.
	retention, _ := topics.Retention(body.RetentionMs)
	topic, err := policy.Check(topics.Request{
		Name:          body.Name,
		Partitions:    body.Partitions,
		Retention:     retention,
		CleanupPolicy: string(body.CleanupPolicy),
	}, load)
	var fieldErr *topics.FieldError
	if errors.As(err, &fieldErr) {
		p := problem(http.StatusBadRequest, "The topic breaks a guardrail", fieldErr.Message)
		p.Field = ptr.To(fieldErr.Field)
		if errors.Is(err, topics.ErrConflict) {
			p.Status, p.Title = http.StatusConflict, "The name is taken"
			return api.CreateTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
		}
		return api.CreateTopic400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := s.clusters.CreateTopic(ctx, customer.Name, topic); errors.Is(err, ErrTopicExists) {
		p := problem(http.StatusConflict, "The name is taken", fmt.Sprintf("topic %s exists", topic.Name))
		p.Field = ptr.To("name")
		return api.CreateTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
	} else if err != nil {
		return nil, err
	}
	s.audit(ctx, principal, customer.Name, "topic created", "topic", topic.Name,
		"partitions", topic.Partitions, "retention_ms", body.RetentionMs, "cleanup_policy", body.CleanupPolicy)
	s.recordTopicChange(ctx, principal, customer.Name, events.TopicCreated, topic.Name, int(topic.Partitions))
	created := api.CreateTopic201JSONResponse{
		Name:              topic.Name,
		Partitions:        int(topic.Partitions),
		ReplicationFactor: int(topic.ReplicationFactor),
		Tiered:            topic.Configs["remote.storage.enable"] == "true",
		CleanupPolicy:     topic.Configs["cleanup.policy"],
		RetentionMs:       ptr.To(body.RetentionMs),
	}
	return created, nil
}

// DeleteTopic implements api.StrictServerInterface: organization admins
// delete their own topics, never Kafka's or the platform's, and every
// deletion is audited.
func (s *Server) DeleteTopic(ctx context.Context, request api.DeleteTopicRequestObject) (api.DeleteTopicResponseObject, error) {
	customer, principal, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.DeleteTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.DeleteTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case !principal.Admin():
		return api.DeleteTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(adminsOnly)}, nil
	case topics.Reserved(request.Topic):
		return api.DeleteTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(request.Topic))}, nil
	}
	owned, _, err := s.sourceTopics(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	if source := postgresSourceOf(owned[request.Topic]); source != "" {
		return api.DeleteTopic409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(problem(http.StatusConflict,
			"The topic belongs to a Postgres source", fmt.Sprintf("Postgres source %s writes topic %s. Remove its table from the source first, and the topic is yours to delete.", source, request.Topic)))}, nil
	}
	if sources := owned[request.Topic]; len(sources) > 0 {
		names := make([]string, len(sources))
		for i, source := range sources {
			names[i] = source.Name
		}
		who := "Custom source " + names[0] + " writes"
		if len(names) > 1 {
			who = "Custom sources " + strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1] + " write"
		}
		return api.DeleteTopic409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(problem(http.StatusConflict,
			"The topic belongs to a custom source", fmt.Sprintf("%s topic %s. Remove it from its sources first, and the topic is yours to delete.", who, request.Topic)))}, nil
	}
	err = s.clusters.DeleteTopic(ctx, customer.Name, request.Topic)
	switch {
	case errors.Is(err, ErrNoSuchTopic):
		return api.DeleteTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(request.Topic))}, nil
	case errors.Is(err, clusters.ErrNotReady):
		return api.DeleteTopic409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	case err != nil:
		return nil, err
	}
	s.audit(ctx, principal, customer.Name, "topic deleted", "topic", request.Topic)
	s.recordTopicChange(ctx, principal, customer.Name, events.TopicDeleted, request.Topic, 0)
	return api.DeleteTopic204Response{}, nil
}

// ChangeTopic implements api.StrictServerInterface: organization admins add
// partitions to their topics or change their retention, within the
// guardrails, and every change is audited. The console warns of what a
// change does to consumers before it is made (docs/console.md); the server
// holds it to the guardrails.
func (s *Server) ChangeTopic(ctx context.Context, request api.ChangeTopicRequestObject) (api.ChangeTopicResponseObject, error) {
	customer, principal, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.ChangeTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ChangeTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case !principal.Admin():
		return api.ChangeTopic403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(adminsOnly)}, nil
	case topics.Reserved(request.Topic):
		return api.ChangeTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(request.Topic))}, nil
	case request.Body == nil || (request.Body.Partitions == nil && request.Body.RetentionMs == nil):
		return api.ChangeTopic400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(
			problem(http.StatusBadRequest, "Say what to change", "Change the partitions, the retention or both."))}, nil
	}
	owned, _, err := s.sourceTopics(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	if source := postgresSourceOf(owned[request.Topic]); source != "" {
		return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict,
			"The topic belongs to a Postgres source", fmt.Sprintf("Postgres source %s writes topic %s, and keeps its settings.", source, request.Topic)))}, nil
	}
	if request.Body.Partitions != nil {
		destination, err := s.landingDestination(ctx, customer.Name, request.Topic, owned[request.Topic])
		if err != nil {
			return nil, err
		}
		if destination != "" {
			p := problem(http.StatusConflict, "A Snowflake destination lands the topic", fmt.Sprintf(
				"The destination %s lands topic %s, whose keys keep their order only while they keep their partitions. Remove the topic from the destination to add partitions.",
				destination, request.Topic))
			p.Field = ptr.To("partitions")
			return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
		}
	}
	policy, err := topicPolicy(customer)
	if err != nil {
		return nil, err
	}
	all, err := s.clusters.Topics(ctx, customer.Name)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(all, func(t TopicSettings) bool { return t.Name == request.Topic })
	if i < 0 {
		return api.ChangeTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(request.Topic))}, nil
	}
	topic := all[i]
	if !topic.Described {
		// Without its configs, the guardrails cannot tell whether it is
		// compacted, nor its retention.
		return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict,
			"The topic's settings could not be read", "Kafka did not describe the topic's settings. Try again in a moment."))}, nil
	}
	load, err := s.clusters.Load(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	change := topics.Change{Partitions: request.Body.Partitions}
	if ms := request.Body.RetentionMs; ms != nil {
		// A retention that is no duration fails the presets check as zero.
		retention, _ := topics.Retention(*ms)
		change.Retention = &retention
	}
	alteration, err := policy.CheckChange(topics.Current{
		Partitions:        topic.Partitions,
		ReplicationFactor: topic.ReplicationFactor,
		RetentionMs:       topic.RetentionMs,
		Compacted:         strings.Contains(topic.CleanupPolicy, topics.Compact),
	}, change, load)
	var fieldErr *topics.FieldError
	if errors.As(err, &fieldErr) {
		p := problem(http.StatusBadRequest, "The change breaks a guardrail", fieldErr.Message)
		p.Field = ptr.To(fieldErr.Field)
		return api.ChangeTopic400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	}
	if err != nil {
		return nil, err
	}
	if alteration.Empty() {
		return api.ChangeTopic200JSONResponse(apiTopic(topic)), nil
	}
	// Once Kafka starts on it, what it applies is audited and recorded,
	// however the request ends.
	ctx = context.WithoutCancel(ctx)
	applied, err := s.clusters.AlterTopic(ctx, customer.Name, topic.Name, alteration)
	changed := topic
	if applied.Partitions > 0 {
		changed.Partitions = applied.Partitions
	}
	if ms, err := strconv.ParseInt(applied.Set["retention.ms"], 10, 64); err == nil {
		changed.RetentionMs = &ms
	}
	if !applied.Empty() {
		s.audit(ctx, principal, customer.Name, "topic changed", "topic", topic.Name,
			"partitions_before", topic.Partitions, "partitions", changed.Partitions,
			"retention_ms_before", ptr.Deref(topic.RetentionMs, -1), "retention_ms", ptr.Deref(changed.RetentionMs, -1))
		s.recordTopicAlteration(ctx, principal, customer.Name, topic, changed)
	}
	switch {
	case errors.Is(err, ErrNoSuchTopic):
		return api.ChangeTopic404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(topic.Name))}, nil
	case errors.Is(err, clusters.ErrNotReady):
		return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(notReadyYet)}, nil
	case errors.Is(err, ErrTopicChanged):
		detail := "Its partitions changed meanwhile, so none were added. Look at it again, and try again."
		if !applied.Empty() {
			detail = "Its partitions changed meanwhile, so none were added; its retention did change. Look at it again, and try again."
		}
		return api.ChangeTopic409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict, "The topic changed meanwhile", detail))}, nil
	case err != nil:
		return nil, err
	}
	return api.ChangeTopic200JSONResponse(apiTopic(changed)), nil
}

// apiTopic is a topic's settings as the API gives them.
func apiTopic(topic TopicSettings) api.Topic {
	return api.Topic{
		Name:              topic.Name,
		Partitions:        topic.Partitions,
		ReplicationFactor: topic.ReplicationFactor,
		Tiered:            topic.Tiered,
		CleanupPolicy:     topic.CleanupPolicy,
		RetentionMs:       topic.RetentionMs,
	}
}

func noSuchTopic(name string) api.Problem {
	return problem(http.StatusNotFound, "No such topic", fmt.Sprintf("There is no topic %s.", name))
}

// ListTopicConsumerGroups implements api.StrictServerInterface.
func (s *Server) ListTopicConsumerGroups(ctx context.Context, request api.ListTopicConsumerGroupsRequestObject) (api.ListTopicConsumerGroupsResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.ListTopicConsumerGroups404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ListTopicConsumerGroups403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case topics.Reserved(request.Topic):
		return api.ListTopicConsumerGroups404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(noSuchTopic(request.Topic))}, nil
	}
	groups, err := s.clusters.TopicConsumerGroups(ctx, customer.Name, request.Topic)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.ListTopicConsumerGroups409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	return api.ListTopicConsumerGroups200JSONResponse{Groups: slices.DeleteFunc(groups, platformGroup)}, nil
}

// audit logs a change a user made to a customer's cluster, with who made it.
func (s *Server) audit(ctx context.Context, principal Principal, tenant, change string, attributes ...any) {
	s.logger.InfoContext(ctx, change, append([]any{
		"audit", true, "tenant", tenant, "user", principal.UserID, "organization", principal.OrganizationID,
	}, attributes...)...)
}
