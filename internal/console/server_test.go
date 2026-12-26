package console

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/clerk/clerk-sdk-go/v2"
	"github.com/go-jose/go-jose/v3"
	josejwt "github.com/go-jose/go-jose/v3/jwt"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/clusters"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/topics"
)

const (
	frontendAPI = "test-instance.clerk.accounts.dev"
	origin      = "http://localhost:8088"
	staffOrg    = "org_staff"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

var publishableKey = "pk_test_" + base64.StdEncoding.EncodeToString([]byte(frontendAPI+"$"))

// fakeCustomers holds acme, of organization org_acme, and globex, of
// org_globex.
type fakeCustomers struct {
	customers []v1alpha1.Customer
	// collisions is how many creations yet fail as if the ID were taken.
	collisions int
	// deleted lists the customers deleted, by ID.
	deleted []string
	// changed makes every change fail as if the customer had changed.
	changed bool
}

func newFakeCustomers() *fakeCustomers {
	customer := func(id, org string) v1alpha1.Customer {
		c := v1alpha1.Customer{
			ObjectMeta: metav1.ObjectMeta{
				Name:              id,
				Generation:        1,
				Labels:            map[string]string{v1alpha1.ClerkOrganizationLabel: org},
				CreationTimestamp: metav1.NewTime(time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)),
			},
			Spec: v1alpha1.CustomerSpec{DisplayName: strings.ToUpper(id[:1]) + id[1:], Profile: "dev", ClerkOrganizationID: org},
		}
		c.Status.BootstrapAddress = "bootstrap." + id + ".kafka.changeport.test:9094"
		c.Status.Conditions = []metav1.Condition{
			{Type: v1alpha1.ConditionCertificateIssued, Status: "True", Reason: "Done", Message: "Issued", ObservedGeneration: 1},
			{Type: v1alpha1.ConditionReady, Status: "True", Reason: "Done", Message: "Clients can connect", ObservedGeneration: 1},
		}
		return c
	}
	return &fakeCustomers{customers: []v1alpha1.Customer{customer("globex", "org_globex"), customer("acme", "org_acme")}}
}

func (f *fakeCustomers) ByOrganization(_ context.Context, organizationID string) ([]v1alpha1.Customer, error) {
	var customers []v1alpha1.Customer
	for i := range f.customers {
		if f.customers[i].Spec.ClerkOrganizationID == organizationID {
			customers = append(customers, f.customers[i])
		}
	}
	slices.SortFunc(customers, environmentOrder)
	return customers, nil
}

func (f *fakeCustomers) List(context.Context) ([]v1alpha1.Customer, error) {
	return append([]v1alpha1.Customer(nil), f.customers...), nil
}

func (f *fakeCustomers) Get(_ context.Context, id string) (*v1alpha1.Customer, error) {
	for i := range f.customers {
		if f.customers[i].Name == id {
			return &f.customers[i], nil
		}
	}
	return nil, nil
}

func (f *fakeCustomers) Create(_ context.Context, customer *v1alpha1.Customer) error {
	if existing, _ := f.Get(context.Background(), customer.Name); existing != nil || f.collisions > 0 {
		f.collisions--
		return ErrCustomerExists
	}
	customer.Generation = 1
	customer.CreationTimestamp = metav1.NewTime(time.Date(2026, 10, 24, 0, 0, 0, 0, time.UTC))
	f.customers = append(f.customers, *customer.DeepCopy())
	return nil
}

func (f *fakeCustomers) Change(_ context.Context, customer *v1alpha1.Customer, change func(*v1alpha1.CustomerSpec)) error {
	i := slices.IndexFunc(f.customers, func(c v1alpha1.Customer) bool { return c.Name == customer.Name })
	if i < 0 || f.changed {
		return ErrCustomerChanged
	}
	change(&f.customers[i].Spec)
	change(&customer.Spec)
	return nil
}

func (f *fakeCustomers) Delete(_ context.Context, id string) error {
	for i := range f.customers {
		if f.customers[i].Name == id {
			f.customers = slices.Delete(f.customers, i, i+1)
			f.deleted = append(f.deleted, id)
			return nil
		}
	}
	return ErrNoSuchCustomer
}

// fakeOrganizations records what the console asks of Clerk. It refuses to
// invite refused@example.com.
type fakeOrganizations struct {
	// created and deleted are the organizations by ID; names by ID.
	created, deleted []string
	names            map[string]string
	// invited are the invitations made, as organization/email/role, and
	// admins the users made admins, as organization/user. Clerk knows no
	// user_gone.
	invited, admins []string
	// memberships are the users' organizations, claimed the organizations
	// of email addresses, members and invitations the organizations' teams.
	memberships map[string][]Membership
	claimed     map[string][]string
	members     map[string][]Member
	invitations map[string][]Invitation
}

func (f *fakeOrganizations) Create(_ context.Context, name string) (string, error) {
	id := fmt.Sprintf("org_new%d", len(f.created)+1)
	f.created = append(f.created, id)
	f.names[id] = name
	return id, nil
}

func (f *fakeOrganizations) Invite(_ context.Context, organizationID, email, role string) error {
	if email == "refused@example.com" {
		return fmt.Errorf("%w: this address is blocked", ErrInvitationRefused)
	}
	f.invited = append(f.invited, organizationID+"/"+email+"/"+role)
	if f.invitations == nil {
		f.invitations = map[string][]Invitation{}
	}
	f.invitations[organizationID] = append(f.invitations[organizationID],
		Invitation{ID: fmt.Sprintf("orginv_%d", len(f.invited)), Email: email, Role: role, CreatedAt: time.Unix(int64(len(f.invited)), 0)})
	return nil
}

func (f *fakeOrganizations) Memberships(_ context.Context, userID string) ([]Membership, error) {
	return f.memberships[userID], nil
}

func (f *fakeOrganizations) Claimed(_ context.Context, email string) ([]string, error) {
	return f.claimed[email], nil
}

func (f *fakeOrganizations) Members(_ context.Context, organizationID string) ([]Member, error) {
	return f.members[organizationID], nil
}

func (f *fakeOrganizations) Invitations(_ context.Context, organizationID string) ([]Invitation, error) {
	return f.invitations[organizationID], nil
}

func (f *fakeOrganizations) RevokeInvitation(_ context.Context, organizationID, invitationID string) error {
	f.invitations[organizationID] = slices.DeleteFunc(f.invitations[organizationID], func(i Invitation) bool { return i.ID == invitationID })
	return nil
}

func (f *fakeOrganizations) SetRole(_ context.Context, organizationID, userID, role string) error {
	for i := range f.members[organizationID] {
		if f.members[organizationID][i].UserID == userID {
			f.members[organizationID][i].Role = role
		}
	}
	return nil
}

func (f *fakeOrganizations) RemoveMember(_ context.Context, organizationID, userID string) error {
	f.members[organizationID] = slices.DeleteFunc(f.members[organizationID], func(m Member) bool { return m.UserID == userID })
	return nil
}

func (f *fakeOrganizations) AddAdmin(_ context.Context, organizationID, userID string) error {
	if userID == "user_gone" {
		return errors.New("clerk: user not found")
	}
	f.admins = append(f.admins, organizationID+"/"+userID)
	return nil
}

func (f *fakeOrganizations) Delete(_ context.Context, organizationID string) error {
	f.deleted = append(f.deleted, organizationID)
	return nil
}

// signer signs session tokens as the test Clerk instance.
type signer struct {
	key   *rsa.PrivateKey
	keyID string
}

func newSigner(t *testing.T, keyID string) signer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return signer{key: key, keyID: keyID}
}

func (s signer) jwk() *clerk.JSONWebKey {
	return &clerk.JSONWebKey{Key: &s.key.PublicKey, KeyID: s.keyID, Algorithm: "RS256", Use: "sig"}
}

// session describes a token's claims.
type session struct {
	user, org, role string
	issuer, party   string
	expires         time.Time
}

// token signs a version 2 session token, as Clerk issues them.
func (s signer) token(t *testing.T, c session) string {
	t.Helper()
	signing, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: s.key},
		(&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", s.keyID))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	claims := map[string]any{
		"sub": c.user, "sid": "sess_1", "v": 2,
		"iss": cmpOr(c.issuer, "https://"+frontendAPI), "azp": cmpOr(c.party, origin),
		"iat": now.Unix(), "nbf": now.Add(-time.Minute).Unix(), "exp": cmpOrTime(c.expires, now.Add(time.Minute)).Unix(),
	}
	if c.org != "" {
		claims["o"] = map[string]any{"id": c.org, "rol": c.role, "slg": c.org}
	}
	token, err := josejwt.Signed(signing).Claims(claims).CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func cmpOrTime(a, b time.Time) time.Time {
	if !a.IsZero() {
		return a
	}
	return b
}

// fixture is a configured console with the customers acme and globex.
type fixture struct {
	handler  http.Handler
	server   *Server
	signer   signer
	clusters *fakeClusters
	// customers and organizations are what the console creates and
	// deletes.
	customers     *fakeCustomers
	organizations *fakeOrganizations
	// sources and databases are the customers' Postgres sources and their
	// databases.
	sources *fakeSources
	// customSources are the customers' custom sources, and subjects their
	// schema registries' subjects.
	customSources *fakeCustomSources
	subjects      *fakeSubjects
	databases     *fakeDatabases
	// destinations are the customers' Snowflake destinations.
	destinations *fakeDestinations
	// events are the customers' timelines, and recorded the changes the
	// console recorded on them.
	events   *fakeEvents
	recorded *fakeRecorder
	// messages are the topics' messages, for their tails.
	messages *fakeMessages
	// alerts are the customers' active alerts, and alertSettings their
	// settings.
	alerts        *fakeAlerts
	alertSettings *fakeAlertSettings
	trialRequests *fakeTrialRequests
	mail          *fakeMail
	// log is what the server logged, as JSON lines.
	log     *bytes.Buffer
	fetches int
}

var ui = fstest.MapFS{
	"index.html":         {Data: []byte(`<!doctype html><script>applyTheme()</script><title>Changeport</title><script type="module" src="/assets/app-1a2b.js"></script>`)},
	"assets/app-1a2b.js": {Data: []byte("console.log(1)")},
	"favicon.svg":        {Data: []byte("<svg/>")},
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		signer:        newSigner(t, "key-1"),
		customers:     newFakeCustomers(),
		organizations: &fakeOrganizations{names: map[string]string{}},
		clusters:      newFakeClusters(),
		sources:       newFakeSources(),
		customSources: &fakeCustomSources{sources: map[string][]v1alpha1.CustomSource{}},
		subjects:      &fakeSubjects{},
		databases:     &fakeDatabases{},
		destinations:  newFakeDestinations(),
		alerts:        newFakeAlerts(),
		events:        newFakeEvents(),
		recorded:      &fakeRecorder{},
		messages:      &fakeMessages{},
		alertSettings: &fakeAlertSettings{settings: map[string]*v1alpha1.AlertSettings{}},
		trialRequests: newFakeTrialRequests(),
		mail:          &fakeMail{},
		log:           &bytes.Buffer{},
	}
	server, err := New(Config{
		PublishableKey:      publishableKey,
		SecretKey:           "sk_test_unused",
		StaffOrganizationID: staffOrg,
		Origins:             []string{origin, "http://localhost:5173"},
		OperatorEmails:      []string{"ops@changeport.test"},
		SupportEmail:        "support@changeport.test",
		DocsURL:             "https://changeport.test/docs/",
	}, Options{
		Customers:     f.customers,
		Organizations: f.organizations,
		TrialRequests: f.trialRequests,
		Mail:          f.mail,
		Clusters:      f.clusters,
		Metrics:       fakeMetrics{},
		Sources:       f.sources,
		CustomSources: f.customSources,
		Subjects:      f.subjects,
		Databases:     f.databases,
		Destinations:  f.destinations,
		KeyWait:       time.Second,
		Alerts:        f.alerts,
		Events:        f.events,
		Recorder:      f.recorded,
		Messages:      f.messages,
		Users:         fakeUsers{"user_3": "Ada Lovelace"},
		AlertSettings: f.alertSettings,
		Receivers:     Receivers{Resolver: resolver{netip.MustParseAddr("93.184.215.14")}},
		AlertPoll:     20 * time.Millisecond,
		// The NAT gateways' addresses of the platform.
		EgressAddresses: []string{"203.0.113.10", "203.0.113.11"},
		UI:              ui,
		Logger:          slog.New(slog.NewJSONHandler(f.log, nil)),
		Keys: func(context.Context) ([]*clerk.JSONWebKey, error) {
			f.fetches++
			return []*clerk.JSONWebKey{f.signer.jwk()}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	f.handler, f.server = server.Handler(), server
	return f
}

// The help menu offers the support address the console is configured with,
// to anyone, and none without one.
func TestConfigNamesTheSupportAddress(t *testing.T) {
	f := newFixture(t)
	status, body, _ := get(t, f.handler, "/api/config", "")
	if status != http.StatusOK || !strings.Contains(body, `"supportEmail":"support@changeport.test"`) {
		t.Errorf("GET /api/config = %d %s, want the support address", status, body)
	}
	response, err := (&Server{config: Config{PublishableKey: publishableKey}}).
		GetConfig(t.Context(), api.GetConfigRequestObject{})
	if err != nil {
		t.Fatal(err)
	}
	if config := response.(api.GetConfig200JSONResponse); config.SupportEmail != nil {
		t.Errorf("supportEmail = %q without one configured, want none", *config.SupportEmail)
	}
}

// The console links diagnoses, alerts and warnings to the customer docs at
// the address it is configured with, joined to their pages by a slash, and
// to none without one.
func TestConfigNamesTheDocs(t *testing.T) {
	f := newFixture(t)
	status, body, _ := get(t, f.handler, "/api/config", "")
	if status != http.StatusOK || !strings.Contains(body, `"docsUrl":"https://changeport.test/docs"`) {
		t.Errorf("GET /api/config = %d %s, want the docs' address without its trailing slash", status, body)
	}
	response, err := (&Server{config: Config{PublishableKey: publishableKey}}).
		GetConfig(t.Context(), api.GetConfigRequestObject{})
	if err != nil {
		t.Fatal(err)
	}
	if config := response.(api.GetConfig200JSONResponse); config.DocsUrl != nil {
		t.Errorf("docsUrl = %q without one configured, want none", *config.DocsUrl)
	}
}

// get requests path with token, if any, and returns the status and body.
func get(t *testing.T, handler http.Handler, path, token string) (int, string, http.Header) {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String(), recorder.Header()
}

func TestAuthorizationMatrix(t *testing.T) {
	f := newFixture(t)
	principals := map[string]string{
		"anonymous":            "",
		"no organization":      f.signer.token(t, session{user: "user_1"}),
		"acme member":          f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"}),
		"acme admin":           f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"}),
		"globex member":        f.signer.token(t, session{user: "user_4", org: "org_globex", role: "member"}),
		"organization without": f.signer.token(t, session{user: "user_5", org: "org_new", role: "admin"}),
		"staff":                f.signer.token(t, session{user: "user_6", org: staffOrg, role: "member"}),
	}
	// want is the status, and a string the body must contain, of each route
	// for each principal.
	type want struct {
		status int
		body   string
	}
	routes := map[string]map[string]want{
		"/api/config": {
			"anonymous": {200, publishableKey}, "no organization": {200, publishableKey}, "acme member": {200, publishableKey},
			"acme admin": {200, publishableKey}, "globex member": {200, publishableKey}, "organization without": {200, publishableKey},
			"staff": {200, publishableKey},
		},
		"/api/me": {
			"anonymous":       {401, "Sign in first"},
			"no organization": {200, `"access":"none"`},
			"acme member":     {200, `"access":"customer","admin":false,"customerID":"acme"`},
			"acme admin":      {200, `"access":"customer","admin":true,"customerID":"acme"`},
			"globex member":   {200, `"customerID":"globex"`},
			// An organization that is no customer yet sees nothing.
			"organization without": {200, `"access":"none","admin":true`},
			"staff":                {200, `"access":"operator"`},
		},
		"/api/customer": {
			"anonymous":       {401, "Sign in first"},
			"no organization": {403, "Choose an organization"},
			"acme member":     {200, `"id":"acme"`},
			"acme admin":      {200, `"id":"acme"`},
			// The customer comes from the token, so globex can only see globex.
			"globex member":        {200, `"id":"globex"`},
			"organization without": {404, "No Kafka cluster yet"},
			"staff":                {403, "not a customer"},
		},
		"/api/operator/customers": {
			"anonymous": {401, "Sign in first"}, "no organization": {403, "Operators only"}, "acme member": {403, "Operators only"},
			"acme admin": {403, "Operators only"}, "globex member": {403, "Operators only"}, "organization without": {403, "Operators only"},
			"staff": {200, `{"customers":[{`},
		},
		"/api/operator/fleet": {
			"anonymous": {401, "Sign in first"}, "no organization": {403, "Operators only"}, "acme member": {403, "Operators only"},
			"acme admin": {403, "Operators only"}, "globex member": {403, "Operators only"}, "organization without": {403, "Operators only"},
			"staff": {200, `"clusters":[{`},
		},
		"/api/trial-requests/mine": {
			"anonymous": {401, "Sign in first"}, "no organization": {200, `{"trialRequests":[]}`}, "acme member": {200, `{"trialRequests":[]}`},
			"acme admin": {200, `{"trialRequests":[]}`}, "globex member": {200, `{"trialRequests":[]}`}, "organization without": {200, `{"trialRequests":[]}`},
			"staff": {200, `{"trialRequests":[]}`},
		},
		"/api/operator/trial-requests": {
			"anonymous": {401, "Sign in first"}, "no organization": {403, "Operators only"}, "acme member": {403, "Operators only"},
			"acme admin": {403, "Operators only"}, "globex member": {403, "Operators only"}, "organization without": {403, "Operators only"},
			"staff": {200, `"id":"tr-pend22"`},
		},
		"/api/operator/customers/acme": {
			"anonymous": {401, "Sign in first"}, "no organization": {403, "Operators only"}, "acme member": {403, "Operators only"},
			"acme admin": {403, "Operators only"}, "globex member": {403, "Operators only"}, "organization without": {403, "Operators only"},
			"staff": {200, `"id":"acme"`},
		},
	}
	// Every customer route acts on the active organization's customer.
	customerRoute := func(member, admin, globex string) map[string]want {
		return map[string]want{
			"anonymous": {401, "Sign in first"}, "no organization": {403, "Choose an organization"},
			"acme member": {200, member}, "acme admin": {200, admin}, "globex member": {200, globex},
			"organization without": {404, "No Kafka cluster yet"}, "staff": {403, "not a customer"},
		}
	}
	routes["/api/customer/connection"] = customerRoute(
		`"bootstrapAddress":"bootstrap.acme.kafka.changeport.test:9094"`,
		`"caCertificate":"-----BEGIN CERTIFICATE-----`,
		`"bootstrapAddress":"bootstrap.globex.kafka.changeport.test:9094"`)
	routes["/api/customer/health"] = customerRoute(`"name":"acme-dual-role-0"`, `"underReplicatedPartitions":0`, `"name":"globex-dual-role-0"`)
	routes["/api/customer/topics"] = customerRoute(`"name":"acme-orders"`, `"tiered":true`, `"name":"globex-orders"`)
	routes["/api/customer/throughput"] = customerRoute(`"bytesIn":[{`, `"range":"1h"`, `"stepSeconds":60`)
	routes["/api/customer/consumer-groups"] = customerRoute(`"lagSeconds":82800,"topic":"acme-orders"`, `"lagMessages":42`, `"topic":"globex-orders"`)
	routes["/api/customer/topic-policy"] = customerRoute(`"max":12`, `"replicationFactor":1`, `"maxNameLength":200`)
	routes["/api/customer/alerts"] = customerRoute(`"summary":"acme-billing is behind"`, `"consumerGroup":"acme-billing"`, `{"alerts":[]}`)
	routes["/api/customer/alert-settings"] = customerRoute(`"consumerLag":{"enabled":true,"seconds":600}`, `"receivers":{}`, `"percent":5`)
	routes["/api/customer/team"] = customerRoute(`"members":[]`, `"invitations":[]`, `"members":[]`)
	routes["/api/customer/health-history?topic=acme-orders"] = customerRoute(`"stepSeconds":900`, `"level":"healthy"`, `"current":{`)
	routes["/api/customer/diagnoses"] = customerRoute(`"diagnoses":[`, `"diagnoses":[`, `"diagnoses":[`)
	routes["/api/customer/topology"] = customerRoute(`"name":"acme-orders"`, `"group":"billing"`, `"name":"globex-orders"`)
	routes["/api/customer/events"] = customerRoute(`"message":"Topic acme-orders was created`, `"kind":"broker.restarted"`, `"events":[]`)
	routes["/api/customer/consumer-groups/billing/lag"] = customerRoute(`"topic":"acme-orders"`, `"lagSeconds":[{`, `"topic":"globex-orders"`)
	routes["/api/customer/topics/acme-orders/consumer-groups"] = customerRoute(`{"groups":[]}`, `{"groups":[]}`, `{"groups":[]}`)
	routes["/api/customer/topics/acme-orders/producers"] = customerRoute(`"producers":[]`, `"heldBack":0`, `"producers":[]`)
	// An organization without a cluster has no environments, rather than
	// none to act on.
	environments := customerRoute(`"customerID":"acme","default":true`, `"limit":5`, `"customerID":"globex"`)
	environments["organization without"] = want{200, `{"environments":[],"limit":5}`}
	routes["/api/customer/environments"] = environments
	// Only an organization's admins may download its credentials.
	clientProperties := customerRoute("", "sasl.jaas.config=", "")
	clientProperties["acme member"] = want{403, "Admins only"}
	clientProperties["globex member"] = want{403, "Admins only"}
	routes["/api/customer/client-properties"] = clientProperties
	for route, byPrincipal := range routes {
		for principal, token := range principals {
			w, ok := byPrincipal[principal]
			if !ok {
				t.Fatalf("no expectation for %s on %s", principal, route)
			}
			status, body, _ := get(t, f.handler, route, token)
			if status != w.status || !strings.Contains(body, w.body) {
				t.Errorf("%s GET %s = %d %s, want %d containing %s", principal, route, status, body, w.status, w.body)
			}
			if principal == "globex member" && strings.Contains(body, "acme") {
				t.Errorf("globex member GET %s sees acme: %s", route, body)
			}
		}
	}
	if f.fetches != 1 {
		t.Errorf("fetched the signing keys %d times, want once", f.fetches)
	}
}

func TestOperatorsSeeEveryCustomer(t *testing.T) {
	f := newFixture(t)
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "member"})
	status, body, _ := get(t, f.handler, "/api/operator/customers", staff)
	if status != 200 {
		t.Fatalf("GET /api/operator/customers = %d %s", status, body)
	}
	var list api.CustomerList
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Customers) != 2 || list.Customers[0].Id != "acme" || list.Customers[1].Id != "globex" {
		t.Errorf("customers = %+v, want acme and globex by ID", list.Customers)
	}
	acme := list.Customers[0]
	if !acme.Ready || acme.Status.Reason != "Done" || len(acme.Conditions) != 2 || acme.Conditions[0].Type != api.CertificateIssued {
		t.Errorf("acme = %+v", acme)
	}
	if status, body, _ := get(t, f.handler, "/api/operator/customers/initech", staff); status != 404 {
		t.Errorf("GET an unknown customer = %d %s, want 404", status, body)
	}
	if status, _, _ := get(t, f.handler, "/api/operator/customers/Not_An_ID", staff); status != 404 {
		t.Errorf("GET an invalid customer ID = %d, want 404: no customer has it", status)
	}
}

func TestInvalidTokensAreRefused(t *testing.T) {
	f := newFixture(t)
	impostor := newSigner(t, "key-1")
	stranger := newSigner(t, "key-2")
	tokens := map[string]string{
		"signed by another key":       impostor.token(t, session{user: "user_1", org: "org_acme", role: "admin"}),
		"an unknown key":              stranger.token(t, session{user: "user_1", org: "org_acme", role: "admin"}),
		"for another origin":          f.signer.token(t, session{user: "user_1", org: "org_acme", party: "https://evil.example"}),
		"from another Clerk instance": f.signer.token(t, session{user: "user_1", org: "org_acme", issuer: "https://other.clerk.accounts.dev"}),
		"expired":                     f.signer.token(t, session{user: "user_1", org: "org_acme", expires: time.Now().Add(-time.Hour)}),
		"without a user":              f.signer.token(t, session{org: "org_acme"}),
		"not a JWT":                   "garbage",
	}
	for name, token := range tokens {
		status, body, header := get(t, f.handler, "/api/customer", token)
		if status != 401 || header.Get("WWW-Authenticate") != "Bearer" {
			t.Errorf("a token %s: GET /api/customer = %d %s, want 401", name, status, body)
		}
	}
	// The unknown key made the console fetch the keys once more at most.
	if f.fetches > 2 {
		t.Errorf("fetched the signing keys %d times", f.fetches)
	}
}

func TestUnknownKeysDoNotFloodClerk(t *testing.T) {
	now := time.Now()
	fetches := 0
	keys := &keySet{now: func() time.Time { return now }, logger: discard, fetch: func(context.Context) ([]*clerk.JSONWebKey, error) {
		fetches++
		return nil, nil
	}}
	for range 10 {
		if _, err := keys.key(t.Context(), "forged"); err == nil {
			t.Fatal("found a key that does not exist")
		}
	}
	if fetches != 1 {
		t.Errorf("fetched %d times for 10 unknown keys within a minute, want 1", fetches)
	}
	now = now.Add(refetchInterval)
	_, _ = keys.key(t.Context(), "forged")
	if fetches != 2 {
		t.Errorf("fetched %d times after a minute, want 2", fetches)
	}
}

func TestFailedKeyFetchesAreRetriedSoonThenLessOften(t *testing.T) {
	now := time.Now()
	down := func(context.Context) ([]*clerk.JSONWebKey, error) { return nil, errors.New("clerk is down") }
	keys := &keySet{now: func() time.Time { return now }, logger: discard, fetch: down}
	// Each failure doubles the wait, up to lastRetry.
	for _, wait := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		if _, err := keys.key(t.Context(), "key-1"); err == nil {
			t.Fatal("found a key while Clerk is down")
		}
		if got := keys.nextFetch.Sub(now); got != wait {
			t.Errorf("waits %v after %d failures, want %v", got, keys.failures, wait)
		}
		now = now.Add(wait)
	}
	signer := newSigner(t, "key-1")
	keys.fetch = func(context.Context) ([]*clerk.JSONWebKey, error) { return []*clerk.JSONWebKey{signer.jwk()}, nil }
	if _, err := keys.key(t.Context(), "key-1"); err != nil {
		t.Errorf("did not fetch once Clerk was back: %v", err)
	}
	if keys.failures != 0 || keys.nextFetch.Sub(now) != refetchInterval {
		t.Errorf("after a success: %d failures, next fetch in %v", keys.failures, keys.nextFetch.Sub(now))
	}
}

func TestWarmFetchesTheKeysUntilItHasThem(t *testing.T) {
	signer := newSigner(t, "key-1")
	attempts := 0
	keys := &keySet{now: time.Now, logger: discard, fetch: func(context.Context) ([]*clerk.JSONWebKey, error) {
		attempts++
		if attempts < 3 {
			return nil, errors.New("clerk is down")
		}
		return []*clerk.JSONWebKey{signer.jwk()}, nil
	}}
	keys.warm(t.Context())
	if attempts != 3 || len(keys.keys) != 1 {
		t.Errorf("warm made %d attempts and has %d keys, want 3 and 1", attempts, len(keys.keys))
	}
}

func TestUnconfiguredConsoleFailsClosed(t *testing.T) {
	signer := newSigner(t, "key-1")
	for name, config := range map[string]Config{
		"nothing":           {},
		"no secret key":     {PublishableKey: publishableKey, StaffOrganizationID: staffOrg, Origins: []string{origin}},
		"no staff":          {PublishableKey: publishableKey, SecretKey: "sk_test_x", Origins: []string{origin}},
		"no publishable":    {SecretKey: "sk_test_x", StaffOrganizationID: staffOrg, Origins: []string{origin}},
		"no origins at all": {PublishableKey: publishableKey, SecretKey: "sk_test_x", StaffOrganizationID: staffOrg},
	} {
		server, err := New(config, Options{Customers: newFakeCustomers(), UI: ui, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		handler := server.Handler()
		token := signer.token(t, session{user: "user_1", org: staffOrg})
		for _, route := range []string{"/api/config", "/api/me", "/api/customer", "/api/operator/customers"} {
			if status, body, _ := get(t, handler, route, token); status != 503 || !strings.Contains(body, "not configured") {
				t.Errorf("%s: GET %s = %d %s, want 503", name, route, status, body)
			}
		}
		// The web app still loads, to say so.
		if status, _, _ := get(t, handler, "/", ""); status != 200 {
			t.Errorf("%s: GET / = %d, want 200", name, status)
		}
	}
}

func TestInvalidPublishableKey(t *testing.T) {
	_, err := New(Config{PublishableKey: "pk_test_!!!", SecretKey: "sk", StaffOrganizationID: staffOrg, Origins: []string{origin}},
		Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err == nil {
		t.Error("New() accepted a publishable key without a Frontend API")
	}
}

func TestFrontendAPI(t *testing.T) {
	if got, err := FrontendAPI(publishableKey); err != nil || got != frontendAPI {
		t.Errorf("FrontendAPI() = %q, %v, want %s", got, err, frontendAPI)
	}
	live := "pk_live_" + base64.StdEncoding.EncodeToString([]byte("clerk.changeport.io$"))
	if got, err := FrontendAPI(live); err != nil || got != "clerk.changeport.io" {
		t.Errorf("FrontendAPI(live) = %q, %v", got, err)
	}
	for _, key := range []string{"", "sk_test_abc", "pk_test_" + base64.StdEncoding.EncodeToString([]byte("no-dollar")), "pk_test_" + base64.StdEncoding.EncodeToString([]byte("a/b$"))} {
		if got, err := FrontendAPI(key); err == nil {
			t.Errorf("FrontendAPI(%q) = %q, want an error", key, got)
		}
	}
}

func TestWebApp(t *testing.T) {
	f := newFixture(t)
	status, body, header := get(t, f.handler, "/", "")
	if status != 200 || !strings.Contains(body, "<title>Changeport</title>") {
		t.Fatalf("GET / = %d %s", status, body)
	}
	csp := header.Get("Content-Security-Policy")
	for _, want := range []string{
		"script-src 'self' https://" + frontendAPI + " https://cdn.protect.clerk.com ",
		"connect-src 'self' https://" + frontendAPI + " https://*.protect.clerk.com:*;",
		"frame-ancestors 'none'",
	} {
		if !strings.Contains(csp, want) {
			t.Errorf("Content-Security-Policy %q lacks %q", csp, want)
		}
	}
	// index.html's inline script, which applies the theme, and no other.
	sum := sha256.Sum256([]byte("applyTheme()"))
	if hash := "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "';"; !strings.Contains(csp, hash) || strings.Count(csp, "sha256-") != 1 {
		t.Errorf("Content-Security-Policy %q allows other inline scripts than %s", csp, hash)
	}
	if header.Get("Cache-Control") != "no-cache" || header.Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("GET / headers = %v", header)
	}
	// The app's own routes load index.html too.
	if status, body, _ := get(t, f.handler, "/operator/customers/acme", ""); status != 200 || !strings.Contains(body, "<title>Changeport</title>") {
		t.Errorf("GET an app route = %d %s, want index.html", status, body)
	}
	if status, _, header := get(t, f.handler, "/assets/app-1a2b.js", ""); status != 200 || !strings.Contains(header.Get("Cache-Control"), "immutable") {
		t.Errorf("GET an asset = %d %v, want cached for good", status, header)
	}
	if status, body, _ := get(t, f.handler, "/api/nothing", ""); status != 401 && status != 404 {
		t.Errorf("GET an unknown API route = %d %s", status, body)
	}
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg})
	if status, body, header := get(t, f.handler, "/api/nothing", staff); status != 404 || header.Get("Content-Type") != "application/problem+json" {
		t.Errorf("GET an unknown API route = %d %s, want a 404 problem", status, body)
	}
	if status, _, _ := get(t, f.handler, "/healthz", ""); status != 200 {
		t.Errorf("GET /healthz = %d", status)
	}
}

// fakeClusters has a broker, a topic and credentials for every customer.
type fakeClusters struct {
	// notReady lists customers whose credentials and topics are not there yet.
	notReady map[string]bool
	// topics holds the topics created by the tests, by customer.
	topics map[string][]topics.Topic
	// groups are the consumer groups reading each topic.
	groups map[string][]string
	// deleted records the topics deleted by the tests, as customer/topic.
	deleted []string
	// altered records the changes made to topics, by customer/topic.
	altered map[string]topics.Alteration
	// alterFails makes AlterTopic apply the configs, then fail as this.
	alterFails error
	// undescribed lists topics whose configs Kafka does not describe.
	undescribed map[string]bool
	// transactions and producers are what Kafka says of them, by customer.
	transactions map[string][]Transaction
	producers    map[string][]PartitionProducer
	// transactionsFail makes Transactions fail as this.
	transactionsFail error
	// described are the consumer groups Kafka describes, by customer, when
	// a test sets them.
	described map[string][]ConsumerGroup
	// positions are where groups are on each partition, by customer/group;
	// a time puts a group halfway between a partition's start and end.
	positions map[string][]PartitionPosition
	// committed records the offsets committed by the tests, by
	// customer/group; commitFails makes CommitGroupOffsets commit the first
	// partition only, then fail as this.
	committed   map[string][]PartitionPosition
	commitFails error
	// users are the passwords of Kafka users other than admin, by
	// customer/user.
	users map[string]string
}

func newFakeClusters() *fakeClusters {
	return &fakeClusters{
		notReady: map[string]bool{}, topics: map[string][]topics.Topic{}, groups: map[string][]string{}, altered: map[string]topics.Alteration{},
		positions: map[string][]PartitionPosition{}, committed: map[string][]PartitionPosition{}, users: map[string]string{},
	}
}

func (f *fakeClusters) Load(_ context.Context, id string) (topics.Cluster, error) {
	if f.notReady[id] {
		return topics.Cluster{}, fmt.Errorf("no certificate yet: %w", clusters.ErrNotReady)
	}
	load := topics.Cluster{Topics: []string{"__consumer_offsets", id + "-orders", id + ".events"}, Replicas: 52, Brokers: 1}
	for _, t := range f.topics[id] {
		load.Topics = append(load.Topics, t.Name)
		load.Replicas += int(t.Partitions) * int(t.ReplicationFactor)
	}
	return load, nil
}

func (f *fakeClusters) CreateTopic(_ context.Context, id string, topic topics.Topic) error {
	f.topics[id] = append(f.topics[id], topic)
	return nil
}

func (f *fakeClusters) DeleteTopic(_ context.Context, id, name string) error {
	if name != id+"-orders" {
		return ErrNoSuchTopic
	}
	f.deleted = append(f.deleted, id+"/"+name)
	return nil
}

func (f *fakeClusters) AlterTopic(_ context.Context, id, name string, alteration topics.Alteration) (topics.Alteration, error) {
	if name != id+"-orders" && !slices.ContainsFunc(f.topics[id], func(t topics.Topic) bool { return t.Name == name }) {
		return topics.Alteration{}, ErrNoSuchTopic
	}
	if f.alterFails != nil {
		applied := topics.Alteration{Set: alteration.Set, Remove: alteration.Remove}
		f.altered[id+"/"+name] = applied
		return applied, f.alterFails
	}
	f.altered[id+"/"+name] = alteration
	return alteration, nil
}

func (f *fakeClusters) Transactions(_ context.Context, id string) ([]Transaction, error) {
	if f.transactionsFail != nil {
		return nil, f.transactionsFail
	}
	return f.transactions[id], nil
}

func (f *fakeClusters) Producers(_ context.Context, id string, topics ...string) ([]PartitionProducer, error) {
	return slices.DeleteFunc(slices.Clone(f.producers[id]), func(p PartitionProducer) bool { return !slices.Contains(topics, p.Topic) }), nil
}

func (f *fakeClusters) ConsumerGroups(_ context.Context, id string) ([]ConsumerGroup, error) {
	if described, ok := f.described[id]; ok {
		return described, nil
	}
	return []ConsumerGroup{{Name: "billing", State: "Stable", Members: []GroupMember{
		{ClientID: id + "-billing-1", Assigned: map[string]int{id + "-orders": 3}},
	}}}, nil
}

func (f *fakeClusters) GroupPositions(_ context.Context, id, group string, names []string, to Position) ([]PartitionPosition, error) {
	var positions []PartitionPosition
	for _, p := range f.positions[id+"/"+group] {
		if len(names) > 0 && !slices.Contains(names, p.Topic) {
			continue
		}
		switch to.To {
		case api.PositionChangeToEarliest:
			p.Target, p.TargetTime = p.Start, time.UnixMilli(1).UTC()
		case api.PositionChangeToLatest:
			p.Target = p.End
		default:
			p.Target, p.TargetTime = (p.Start+p.End)/2, to.Time.UTC()
		}
		positions = append(positions, p)
	}
	for _, name := range names {
		if !slices.ContainsFunc(positions, func(p PartitionPosition) bool { return p.Topic == name }) {
			return nil, fmt.Errorf("topic %s: %w", name, ErrNoSuchTopic)
		}
	}
	return positions, nil
}

func (f *fakeClusters) CommitGroupOffsets(_ context.Context, id, group string, positions []PartitionPosition) ([]PartitionPosition, error) {
	if f.commitFails != nil {
		f.committed[id+"/"+group] = positions[:1]
		return positions[:1], f.commitFails
	}
	f.committed[id+"/"+group] = positions
	return positions, nil
}

func (f *fakeClusters) TopicConsumerGroups(_ context.Context, _, topic string) ([]string, error) {
	return append([]string{}, f.groups[topic]...), nil
}

func (f *fakeClusters) Brokers(_ context.Context, id string) ([]Broker, error) {
	return []Broker{{Name: id + "-dual-role-0", Ready: true, Zone: "zone-a"}}, nil
}

func (f *fakeClusters) KafkaVersion(_ context.Context, id string) (string, error) {
	if f.notReady[id] {
		return "", nil
	}
	return "4.3.1", nil
}

func (f *fakeClusters) Topics(_ context.Context, id string) ([]TopicSettings, error) {
	if f.notReady[id] {
		return nil, fmt.Errorf("no certificate yet: %w", clusters.ErrNotReady)
	}
	week := int64(7 * 24 * time.Hour / time.Millisecond)
	settings := []TopicSettings{{Name: id + "-orders", Partitions: 3, ReplicationFactor: 1, Tiered: true, CleanupPolicy: "delete", RetentionMs: &week, Described: !f.undescribed[id+"-orders"]}}
	for _, t := range f.topics[id] {
		settings = append(settings, TopicSettings{
			Name: t.Name, Partitions: int(t.Partitions), ReplicationFactor: int(t.ReplicationFactor),
			CleanupPolicy: cmp.Or(t.Configs["cleanup.policy"], "delete"), RetentionMs: &week, Described: !f.undescribed[t.Name],
		})
	}
	return settings, nil
}

func (f *fakeClusters) AdminCredentials(_ context.Context, id string) (string, error) {
	if f.notReady[id] {
		return "", fmt.Errorf("no password yet: %w", clusters.ErrNotReady)
	}
	return `org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="` + id + `-secret";`, nil
}

func (f *fakeClusters) UserCredentials(_ context.Context, id, user string) (string, error) {
	password, ok := f.users[id+"/"+user]
	if !ok {
		return "", fmt.Errorf("user %s has no password yet: %w", user, clusters.ErrNotReady)
	}
	return `org.apache.kafka.common.security.scram.ScramLoginModule required username="` + user + `" password="` + password + `";`, nil
}

func (f *fakeClusters) ListenerCA(context.Context, string) (string, error) {
	return "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----", nil
}

// fakeMetrics answers every query of a tenant with one point per series:
// a topic series named after the tenant, a cluster series of 0, or the lag
// of fakeLags.
type fakeMetrics struct{}

// fakeCaughtUp is when the destination warehouse's orders caught up, since
// when 240 of its changes wait.
var fakeCaughtUp = time.Now().Add(-5 * time.Minute).UTC().Truncate(time.Second)

// fakeLag is a consumer group's lag on the tenant's orders topic.
type fakeLag struct {
	group             string
	seconds, messages float64
	capped            bool
}

// fakeLags are the consumer groups of every tenant, in no particular order.
var fakeLags = []fakeLag{
	{group: "billing", seconds: 180, messages: 42},
	{group: "search"},
	{group: "archive", seconds: 23 * 3600, messages: 9000, capped: true},
	// The platform's own group, which customers do not see.
	{group: "changeport-registry", seconds: 1, messages: 1},
}

func (fakeMetrics) Instant(_ context.Context, tenant string, q metrics.Query, filter metrics.Filter, at time.Time) ([]metrics.Series, error) {
	if lag, ok := map[metrics.Query]func(fakeLag) float64{
		metrics.LagSeconds:  func(l fakeLag) float64 { return l.seconds },
		metrics.LagMessages: func(l fakeLag) float64 { return l.messages },
		metrics.LagCapped: func(l fakeLag) float64 {
			if l.capped {
				return 1
			}
			return 0
		},
		metrics.LagMeasured: func(fakeLag) float64 { return float64(at.Unix()) },
	}[q]; ok {
		var series []metrics.Series
		if filter.ConsumerGroup == "" {
			series = append(series, metrics.Series{
				Labels: map[string]string{"consumer_group": "changeport.sink.warehouse", "topic": "app.public.orders"},
				Points: []metrics.Point{{Time: at, Value: lag(fakeLag{seconds: 240, messages: 240})}},
			})
		}
		for _, l := range fakeLags {
			if filter.ConsumerGroup != "" && filter.ConsumerGroup != l.group {
				continue
			}
			series = append(series, metrics.Series{
				Labels: map[string]string{"consumer_group": l.group, "topic": tenant + "-orders"},
				Points: []metrics.Point{{Time: at, Value: lag(l)}},
			})
		}
		return series, nil
	}
	if q == metrics.SinkCaughtUp {
		return []metrics.Series{{
			Labels: map[string]string{"destination": "warehouse", "table": "public.orders"},
			Points: []metrics.Point{{Time: at, Value: float64(fakeCaughtUp.Unix())}},
		}}, nil
	}
	if (q == metrics.MergedRows || q == metrics.MergedBytes) && filter.Window == 30*time.Minute {
		// The destination warehouse, at its pace of 15 minutes, merged 2
		// rows of orders a second over two of them, of 400 bytes each.
		value := 2.0
		if q == metrics.MergedBytes {
			value = 800
		}
		return []metrics.Series{{
			Labels: map[string]string{"destination": "warehouse", "table": "public.orders"},
			Points: []metrics.Point{{Time: at, Value: value}},
		}}, nil
	}
	if q == metrics.BytesRejected || q == metrics.ProducerTopicErrors {
		// Nothing refused: brokers report these only once a topic refuses
		// something.
		return nil, nil
	}
	labels := map[string]string{"topic": tenant + "-orders"}
	value := 1024.0
	if expr, _ := metrics.Expr(q, tenant, metrics.Filter{}); !strings.Contains(expr, "topic") {
		labels, value = map[string]string{}, 0
	}
	return []metrics.Series{{Labels: labels, Points: []metrics.Point{{Time: at, Value: value}}}}, nil
}

// Fleet: acme's one broker is healthy; globex has 2 partitions offline and
// reports a volume 85% full.
func (fakeMetrics) Fleet(_ context.Context, q metrics.FleetQuery, _ time.Time) (map[string]float64, error) {
	switch q {
	case metrics.FleetActiveControllers, metrics.FleetActiveBrokers:
		return map[string]float64{"acme": 1, "globex": 1}, nil
	case metrics.FleetOfflinePartitions:
		return map[string]float64{"acme": 0, "globex": 2}, nil
	case metrics.FleetVolumeUsed:
		return map[string]float64{"globex": 0.85}, nil
	}
	return map[string]float64{"acme": 0, "globex": 0}, nil
}

func (fakeMetrics) Range(_ context.Context, tenant string, q metrics.Query, filter metrics.Filter, start, end time.Time, step time.Duration) ([]metrics.Series, error) {
	switch q {
	case metrics.TopicHealth, metrics.GroupHealth:
		// Healthy all day: no series.
		return nil, nil
	case metrics.HealthChecked:
		checked := metrics.Series{Labels: map[string]string{}}
		for t := start; !t.After(end); t = t.Add(step) {
			checked.Points = append(checked.Points, metrics.Point{Time: t, Value: 1})
		}
		return []metrics.Series{checked}, nil
	}
	if q == metrics.LagSeconds {
		if filter.ConsumerGroup != "" && filter.ConsumerGroup != "billing" {
			return nil, nil
		}
		// The billing group fell behind over the hour; the others have no
		// history.
		billing := metrics.Series{Labels: map[string]string{"consumer_group": "billing", "topic": tenant + "-orders"}}
		for t, v := start, 0.0; !t.After(end); t, v = t.Add(step), v+3 {
			billing.Points = append(billing.Points, metrics.Point{Time: t, Value: v})
		}
		return []metrics.Series{billing}, nil
	}
	one := metrics.Series{Labels: map[string]string{"topic": tenant + "-orders"}}
	for t := start; !t.After(end); t = t.Add(step) {
		one.Points = append(one.Points, metrics.Point{Time: t, Value: 10})
	}
	// A second topic, so that the series must be added up.
	two := metrics.Series{Labels: map[string]string{"topic": tenant + "-payments"}, Points: one.Points}
	if filter.Topic != "" {
		return slices.DeleteFunc([]metrics.Series{one, two}, func(s metrics.Series) bool { return s.Labels["topic"] != filter.Topic }), nil
	}
	return []metrics.Series{one, two}, nil
}

func TestClientPropertiesDownload(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body, header := get(t, f.handler, "/api/customer/client-properties", admin)
	if status != 200 {
		t.Fatalf("GET client.properties = %d %s", status, body)
	}
	for _, want := range []string{
		"bootstrap.servers=bootstrap.acme.kafka.changeport.test:9094\n",
		"security.protocol=SASL_SSL\n",
		`password="acme-secret"`,
		"ssl.truststore.certificates=-----BEGIN CERTIFICATE-----",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("client.properties lacks %q:\n%s", want, body)
		}
	}
	if got := header.Get("Content-Disposition"); got != `attachment; filename="client.properties"` {
		t.Errorf("Content-Disposition = %q", got)
	}
	if header.Get("Cache-Control") != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store for a file with a password", header.Get("Cache-Control"))
	}
}

func TestNotReadyClusters(t *testing.T) {
	f := newFixture(t)
	f.clusters.notReady["acme"] = true
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	for _, route := range []string{"/api/customer/client-properties", "/api/customer/topics"} {
		if status, body, _ := get(t, f.handler, route, admin); status != 409 || !strings.Contains(body, "not ready yet") {
			t.Errorf("GET %s of a cluster without credentials = %d %s, want 409", route, status, body)
		}
	}
}

func TestThroughput(t *testing.T) {
	f := newFixture(t)
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body, _ := get(t, f.handler, "/api/customer/throughput?range=6h", member)
	if status != 200 {
		t.Fatalf("GET throughput = %d %s", status, body)
	}
	var throughput api.Throughput
	if err := json.Unmarshal([]byte(body), &throughput); err != nil {
		t.Fatal(err)
	}
	if throughput.Range != "6h" || throughput.StepSeconds != 300 || len(throughput.BytesIn) != 73 {
		t.Errorf("throughput = %s with %d points every %ds, want 6h with 73 points every 300s", throughput.Range, len(throughput.BytesIn), throughput.StepSeconds)
	}
	// Two topics of 10 bytes per second each.
	if throughput.BytesIn[0].Value != 20 || !throughput.BytesIn[0].Time.Before(throughput.BytesIn[1].Time) {
		t.Errorf("the first points are %+v and %+v, want 20 in time order", throughput.BytesIn[0], throughput.BytesIn[1])
	}
	if status, _, _ := get(t, f.handler, "/api/customer/throughput?range=1y", member); status != 400 {
		t.Errorf("GET throughput for a year = %d, want 400", status)
	}
}

// send makes a request with a method and a JSON body, if any.
func send(t *testing.T, handler http.Handler, method, path, token, body string) (int, string) {
	t.Helper()
	var reader io.Reader = http.NoBody
	if body != "" {
		reader = strings.NewReader(body)
	}
	request := httptest.NewRequestWithContext(t.Context(), method, path, reader)
	request.Header.Set("Authorization", "Bearer "+token)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.String()
}

const newTopic = `{"name":"invoices","partitions":3,"retentionMs":3600000,"cleanupPolicy":"delete"}`

func TestOnlyAdminsChangeTopics(t *testing.T) {
	f := newFixture(t)
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "admin"})
	for name, token := range map[string]string{"a member": member, "staff": staff} {
		if status, body := send(t, f.handler, http.MethodPost, "/api/customer/topics", token, newTopic); status != 403 {
			t.Errorf("%s creating a topic = %d %s, want 403", name, status, body)
		}
		if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/topics/acme-orders", token, ""); status != 403 {
			t.Errorf("%s deleting a topic = %d %s, want 403", name, status, body)
		}
		if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/acme-orders", token, `{"partitions":6}`); status != 403 {
			t.Errorf("%s changing a topic = %d %s, want 403", name, status, body)
		}
	}
	if len(f.clusters.topics) != 0 || len(f.clusters.deleted) != 0 || len(f.clusters.altered) != 0 {
		t.Errorf("refused requests changed topics: created %v, deleted %v, altered %v", f.clusters.topics, f.clusters.deleted, f.clusters.altered)
	}
}

func TestAdminsCreateTopicsWithinTheGuardrails(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/topics", admin, newTopic)
	if status != 201 || !strings.Contains(body, `"tiered":true`) || !strings.Contains(body, `"retentionMs":3600000`) {
		t.Fatalf("creating a topic = %d %s", status, body)
	}
	created := f.clusters.topics["acme"]
	if len(created) != 1 || created[0].Configs["local.retention.ms"] != "3600000" || created[0].ReplicationFactor != 1 {
		t.Errorf("created %+v, want one tiered topic keeping an hour locally", created)
	}
	if !strings.Contains(f.log.String(), `"msg":"topic created","audit":true,"tenant":"acme","user":"user_3"`) {
		t.Errorf("no audit line for the creation in %s", f.log.String())
	}

	tests := []struct {
		name, body, field string
		status            int
	}{
		{"a reserved name", `{"name":"_secret","partitions":1,"retentionMs":3600000,"cleanupPolicy":"delete"}`, "name", 400},
		{"a taken name", newTopic, "name", 409},
		{"a colliding name", `{"name":"acme_events","partitions":1,"retentionMs":3600000,"cleanupPolicy":"delete"}`, "name", 409},
		{"too many partitions", `{"name":"big","partitions":13,"retentionMs":3600000,"cleanupPolicy":"delete"}`, "partitions", 400},
		{"a retention that is no preset", `{"name":"odd","partitions":1,"retentionMs":1234,"cleanupPolicy":"delete"}`, "retention", 400},
		{"another cleanup policy", `{"name":"odd","partitions":1,"retentionMs":3600000,"cleanupPolicy":"compact,delete"}`, "", 400},
	}
	for _, tt := range tests {
		status, body := send(t, f.handler, http.MethodPost, "/api/customer/topics", admin, tt.body)
		if status != tt.status || (tt.field != "" && !strings.Contains(body, `"field":"`+tt.field+`"`)) {
			t.Errorf("creating a topic with %s = %d %s, want %d about %q", tt.name, status, body, tt.status, tt.field)
		}
	}
	if len(f.clusters.topics["acme"]) != 1 {
		t.Errorf("refused topics were created: %+v", f.clusters.topics["acme"])
	}
}

func TestAdminsDeleteOnlyTheirOwnTopics(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	for _, name := range []string{"__consumer_offsets", "changeport-audit", "unknown"} {
		if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/topics/"+name, admin, ""); status != 404 {
			t.Errorf("deleting %s = %d %s, want 404", name, status, body)
		}
	}
	if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/topics/acme-orders", admin, ""); status != 204 {
		t.Fatalf("deleting acme-orders = %d %s, want 204", status, body)
	}
	if strings.Join(f.clusters.deleted, ",") != "acme/acme-orders" {
		t.Errorf("deleted %v, want acme/acme-orders", f.clusters.deleted)
	}
	if !strings.Contains(f.log.String(), `"msg":"topic deleted","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","topic":"acme-orders"`) {
		t.Errorf("no audit line for the deletion in %s", f.log.String())
	}
}

func TestAdminsChangeTopicsWithinTheGuardrails(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/acme-orders", admin, `{"partitions":6,"retentionMs":3600000}`)
	if status != 200 || !strings.Contains(body, `"partitions":6`) || !strings.Contains(body, `"retentionMs":3600000`) {
		t.Fatalf("changing a topic = %d %s", status, body)
	}
	altered := f.clusters.altered["acme/acme-orders"]
	if altered.Partitions != 6 || altered.Set["retention.ms"] != "3600000" || altered.Set["local.retention.ms"] != "3600000" {
		t.Errorf("altered %+v, want 6 partitions and an hour, kept an hour locally", altered)
	}
	if !strings.Contains(f.log.String(), `"msg":"topic changed","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","topic":"acme-orders","partitions_before":3,"partitions":6,"retention_ms_before":604800000,"retention_ms":3600000`) {
		t.Errorf("no audit line for the change in %s", f.log.String())
	}
	var messages []string
	for _, e := range f.recorded.events {
		messages = append(messages, e.Message)
	}
	if want := []string{
		"Ada Lovelace took topic acme-orders from 3 partitions to 6 partitions in the console; new messages spread over all of them, so messages with one key may now go to another partition.",
		"Ada Lovelace changed the retention of topic acme-orders from 7 days to 1 hour in the console.",
	}; !slices.Equal(messages, want) {
		t.Errorf("recorded %q, want %q", messages, want)
	}

	// Asking for what it already is changes nothing.
	delete(f.clusters.altered, "acme/acme-orders")
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/acme-orders", admin, `{"partitions":3,"retentionMs":604800000}`); status != 200 || len(f.clusters.altered) != 0 {
		t.Errorf("changing nothing = %d %s, altered %v", status, body, f.clusters.altered)
	}

	tests := []struct {
		name, topic, body, field string
		status                   int
	}{
		{"nothing to change", "acme-orders", `{}`, "", 400},
		{"fewer partitions", "acme-orders", `{"partitions":2}`, "partitions", 400},
		{"too many partitions", "acme-orders", `{"partitions":13}`, "partitions", 400},
		{"a retention that is no preset", "acme-orders", `{"retentionMs":1234}`, "retention", 400},
		{"a reserved topic", "__consumer_offsets", `{"partitions":6}`, "", 404},
		{"an unknown topic", "unknown", `{"partitions":6}`, "", 404},
	}
	for _, tt := range tests {
		status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/"+tt.topic, admin, tt.body)
		if status != tt.status || (tt.field != "" && !strings.Contains(body, `"field":"`+tt.field+`"`)) {
			t.Errorf("changing a topic with %s = %d %s, want %d about %q", tt.name, status, body, tt.status, tt.field)
		}
	}
	if len(f.clusters.altered) != 0 {
		t.Errorf("refused changes were made: %v", f.clusters.altered)
	}
}

func TestChangeTopicRefusals(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	f.clusters.topics["acme"] = []topics.Topic{{Name: "addresses", Partitions: 3, ReplicationFactor: 1, Configs: map[string]string{"cleanup.policy": "compact"}}}
	f.clusters.undescribed = map[string]bool{"acme-orders": true}
	tests := []struct {
		name, topic, body, want string
		status                  int
	}{
		{"the retention of a compacted topic", "addresses", `{"retentionMs":3600000}`, `"field":"retention"`, 400},
		{"a retention too long for a duration", "addresses", `{"retentionMs":288230376155311744}`, `"field":"retention"`, 400},
		{"a topic whose settings are unknown", "acme-orders", `{"retentionMs":3600000}`, "could not be read", 409},
	}
	for _, tt := range tests {
		if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/"+tt.topic, admin, tt.body); status != tt.status || !strings.Contains(body, tt.want) {
			t.Errorf("changing %s = %d %s, want %d with %s", tt.name, status, body, tt.status, tt.want)
		}
	}
	// Adding partitions to a compacted topic is fine.
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/addresses", admin, `{"partitions":4}`); status != 200 || !strings.Contains(body, `"partitions":4`) {
		t.Errorf("adding partitions to a compacted topic = %d %s", status, body)
	}
}

// When the partitions fail after the retention changed, what changed is
// audited and recorded, and the admin is told what happened.
func TestChangeTopicPartlyMade(t *testing.T) {
	f := newFixture(t)
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	f.clusters.alterFails = fmt.Errorf("topic acme-orders: %w", ErrTopicChanged)
	status, body := send(t, f.handler, http.MethodPatch, "/api/customer/topics/acme-orders", admin, `{"partitions":6,"retentionMs":3600000}`)
	if status != 409 || !strings.Contains(body, "none were added; its retention did change") {
		t.Fatalf("changing a topic changed meanwhile = %d %s, want 409 saying what changed", status, body)
	}
	if !strings.Contains(f.log.String(), `"partitions_before":3,"partitions":3,"retention_ms_before":604800000,"retention_ms":3600000`) {
		t.Errorf("no audit line for the retention changed in %s", f.log.String())
	}
	if len(f.recorded.events) != 1 || !strings.Contains(f.recorded.events[0].Message, "changed the retention of topic acme-orders from 7 days to 1 hour") {
		t.Errorf("recorded %+v, want the retention change only", f.recorded.events)
	}
}

func TestTopicConsumerGroups(t *testing.T) {
	f := newFixture(t)
	f.clusters.groups["acme-orders"] = []string{"billing", "search"}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	if status, body := send(t, f.handler, http.MethodGet, "/api/customer/topics/acme-orders/consumer-groups", member, ""); status != 200 || body != `{"groups":["billing","search"]}`+"\n" {
		t.Errorf("consumer groups = %d %q", status, body)
	}
}

func TestConsumerGroupsMostBehindFirst(t *testing.T) {
	f := newFixture(t)
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body, _ := get(t, f.handler, "/api/customer/consumer-groups", member)
	if status != 200 {
		t.Fatalf("GET consumer groups = %d %s", status, body)
	}
	var list api.ConsumerGroupLagList
	if err := json.Unmarshal([]byte(body), &list); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, g := range list.Groups {
		got = append(got, fmt.Sprintf("%s/%s %gs %d capped=%t history=%d", g.Group, g.Topic, g.LagSeconds, g.LagMessages, g.Capped, len(g.History)))
	}
	want := []string{
		"archive/acme-orders 82800s 9000 capped=true history=0",
		"billing/acme-orders 180s 42 capped=false history=61",
		"search/acme-orders 0s 0 capped=false history=0",
	}
	if !slices.Equal(got, want) {
		t.Errorf("consumer groups =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if !strings.Contains(body, `"history":[]`) {
		t.Errorf("groups without history have no empty list: %s", body)
	}
}

const newCustomer = `{"displayName":"Initech","profile":"dev-ha","deletionProtection":false,"inviteEmail":"ada@initech.example"}`

func TestOnlyOperatorsProvisionAndDeprovision(t *testing.T) {
	f := newFixture(t)
	for name, token := range map[string]string{
		"a customer's admin": f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"}),
		"no organization":    f.signer.token(t, session{user: "user_1"}),
	} {
		if status, body := send(t, f.handler, http.MethodPost, "/api/operator/customers", token, newCustomer); status != 403 {
			t.Errorf("%s provisioning = %d %s, want 403", name, status, body)
		}
		if status, body := send(t, f.handler, http.MethodDelete, "/api/operator/customers/acme", token, ""); status != 403 {
			t.Errorf("%s deprovisioning = %d %s, want 403", name, status, body)
		}
	}
	if len(f.organizations.created) != 0 || len(f.customers.deleted) != 0 || len(f.customers.customers) != 2 {
		t.Errorf("refused requests changed something: organizations %v, deleted %v", f.organizations.created, f.customers.deleted)
	}
}

func TestOperatorsProvisionCustomers(t *testing.T) {
	f := newFixture(t)
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "member"})
	f.customers.collisions = 2
	status, body := send(t, f.handler, http.MethodPost, "/api/operator/customers", staff, newCustomer)
	if status != 201 {
		t.Fatalf("provisioning = %d %s", status, body)
	}
	var created api.Customer
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^c-[a-km-z2-9]{6}$`).MatchString(created.Id) || created.DisplayName != "Initech" ||
		created.Profile != "dev-ha" || created.Ready || ptr.Deref(created.OrganizationID, "") != "org_new1" {
		t.Errorf("provisioned %s", body)
	}
	customer, _ := f.customers.Get(t.Context(), created.Id)
	if customer == nil || customer.Labels[v1alpha1.ClerkOrganizationLabel] != "org_new1" || customer.Spec.ClerkOrganizationID != "org_new1" {
		t.Fatalf("the customer %s is not linked to its organization: %+v", created.Id, customer)
	}
	if f.organizations.names["org_new1"] != "Initech" || strings.Join(f.organizations.invited, ",") != "org_new1/ada@initech.example/org:admin" {
		t.Errorf("organizations %v, invited %v", f.organizations.names, f.organizations.invited)
	}
	if !strings.Contains(f.log.String(), `"msg":"customer provisioned","audit":true,"tenant":"`+created.Id+`","user":"user_6"`) {
		t.Errorf("no audit line for the provisioning in %s", f.log.String())
	}

	// Without an invitation, the organization starts without members.
	status, body = send(t, f.handler, http.MethodPost, "/api/operator/customers", staff,
		`{"displayName":"  Hooli  ","profile":"production","deletionProtection":true}`)
	if status != 201 || !strings.Contains(body, `"displayName":"Hooli"`) || !strings.Contains(body, `"deletionProtection":true`) {
		t.Errorf("provisioning without an invitation = %d %s", status, body)
	}
	if len(f.organizations.invited) != 1 {
		t.Errorf("invited %v, want only the first", f.organizations.invited)
	}
}

func TestProvisioningRefusesBadRequestsAndUndoesFailures(t *testing.T) {
	f := newFixture(t)
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "member"})
	tests := []struct {
		name, body, field string
	}{
		{"no name", `{"displayName":" ","profile":"dev","deletionProtection":false}`, "displayName"},
		{"a long name", `{"displayName":"` + strings.Repeat("x", 101) + `","profile":"dev","deletionProtection":false}`, "displayName"},
		{"an unknown profile", `{"displayName":"Initech","profile":"huge","deletionProtection":false}`, "profile"},
		{"a malformed address", `{"displayName":"Initech","profile":"dev","deletionProtection":false,"inviteEmail":"Ada <ada@initech.example>"}`, "inviteEmail"},
		{"an address Clerk refuses", `{"displayName":"Initech","profile":"dev","deletionProtection":false,"inviteEmail":"refused@example.com"}`, "inviteEmail"},
	}
	for _, tt := range tests {
		status, body := send(t, f.handler, http.MethodPost, "/api/operator/customers", staff, tt.body)
		if status != 400 || !strings.Contains(body, `"field":"`+tt.field+`"`) {
			t.Errorf("provisioning with %s = %d %s, want 400 about %s", tt.name, status, body, tt.field)
		}
	}
	// Only the refused invitation got as far as an organization, which is
	// gone again.
	if !slices.Equal(f.organizations.created, f.organizations.deleted) || len(f.organizations.created) != 1 {
		t.Errorf("organizations created %v, deleted %v", f.organizations.created, f.organizations.deleted)
	}

	// When no free ID turns up, nothing is left behind.
	f.customers.collisions = 100
	if status, body := send(t, f.handler, http.MethodPost, "/api/operator/customers", staff, newCustomer); status != 500 {
		t.Errorf("provisioning without a free ID = %d %s, want 500", status, body)
	}
	if !slices.Equal(f.organizations.created, f.organizations.deleted) || len(f.customers.customers) != 2 {
		t.Errorf("a failed provisioning left organizations %v (deleted %v) and customers %d", f.organizations.created, f.organizations.deleted, len(f.customers.customers))
	}
}

func TestOperatorsDeprovisionUnprotectedCustomers(t *testing.T) {
	f := newFixture(t)
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "member"})
	f.customers.customers[0].Spec.DeletionProtection = true // globex
	if status, body := send(t, f.handler, http.MethodDelete, "/api/operator/customers/globex", staff, ""); status != 409 || !strings.Contains(body, "Deletion protection is on") {
		t.Errorf("deprovisioning a protected customer = %d %s, want 409", status, body)
	}
	if status, body := send(t, f.handler, http.MethodDelete, "/api/operator/customers/initech", staff, ""); status != 404 {
		t.Errorf("deprovisioning an unknown customer = %d %s, want 404", status, body)
	}
	if status, body := send(t, f.handler, http.MethodDelete, "/api/operator/customers/acme", staff, ""); status != 204 {
		t.Fatalf("deprovisioning acme = %d %s, want 204", status, body)
	}
	if strings.Join(f.customers.deleted, ",") != "acme" {
		t.Errorf("deleted %v, want acme", f.customers.deleted)
	}
	// The organization is kept, no longer linked to a cluster.
	if len(f.organizations.deleted) != 0 {
		t.Errorf("deleted organizations %v", f.organizations.deleted)
	}
	if !strings.Contains(f.log.String(), `"msg":"customer deprovisioned","audit":true,"tenant":"acme","user":"user_6","organization":"`+staffOrg+`","customer_organization":"org_acme"`) {
		t.Errorf("no audit line for the deprovisioning in %s", f.log.String())
	}
}

func TestCustomersBeingDeletedSaySo(t *testing.T) {
	customer := newFakeCustomers().customers[1] // acme, ready
	customer.DeletionTimestamp = ptr.To(metav1.Now())
	customer.Generation = 2
	got := toAPI(&customer)
	if got.Ready || !ptr.Deref(got.Deleting, false) || got.Status.Reason != v1alpha1.ReasonDeprovisioning {
		t.Errorf("a customer just deleted = ready %t, deleting %v, status %+v", got.Ready, got.Deleting, got.Status)
	}
	// Once the controller has seen it, its words count.
	customer.Status.Conditions[1] = metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: "False",
		Reason: v1alpha1.ReasonDeletionProtected, Message: "Deletion protection keeps the cluster", ObservedGeneration: 2,
	}
	if got := toAPI(&customer); got.Status.Message != "Deletion protection keeps the cluster" {
		t.Errorf("status %+v, want the controller's", got.Status)
	}
}
