package console

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// fakeDestinations keeps destinations in memory, by customer.
type fakeDestinations struct {
	destinations map[string][]v1alpha1.SnowflakeDestination
	// key is the public key the destination controller gives a destination
	// the first time it is read after its creation; none if empty, as if
	// the controller were slow.
	key string
	// changed makes the next updates fail, as many as it says, as if the
	// destination changed meanwhile.
	changed int
	// keyAfter is how many reads of a new destination pass before the
	// controller gives it its key.
	keyAfter int
	reads    int
	// deleted records the destinations deleted, as customer/destination.
	deleted []string
}

func newFakeDestinations() *fakeDestinations {
	return &fakeDestinations{destinations: map[string][]v1alpha1.SnowflakeDestination{}, key: testPublicKey()}
}

// testPublicKey is a destination's public key, as its status holds it.
var testPublicKey = sync.OnceValue(func() string {
	key, _, err := snowflake.GenerateKey()
	if err != nil {
		panic(err)
	}
	public, err := snowflake.PublicKey(&key.PublicKey)
	if err != nil {
		panic(err)
	}
	return public
})

func (f *fakeDestinations) index(customerID, name string) int {
	return slices.IndexFunc(f.destinations[customerID], func(d v1alpha1.SnowflakeDestination) bool { return d.Name == name })
}

func (f *fakeDestinations) List(_ context.Context, customerID string) ([]v1alpha1.SnowflakeDestination, error) {
	var list []v1alpha1.SnowflakeDestination
	for _, d := range f.destinations[customerID] {
		list = append(list, *d.DeepCopy())
	}
	return list, nil
}

func (f *fakeDestinations) Get(_ context.Context, customerID, name string) (*v1alpha1.SnowflakeDestination, error) {
	i := f.index(customerID, name)
	if i < 0 {
		return nil, nil
	}
	stored := &f.destinations[customerID][i]
	if f.reads++; stored.Status.PublicKey == "" && f.reads > f.keyAfter {
		stored.Status.PublicKey = f.key
	}
	return stored.DeepCopy(), nil
}

func (f *fakeDestinations) Create(_ context.Context, customerID string, destination *v1alpha1.SnowflakeDestination) error {
	if f.index(customerID, destination.Name) >= 0 {
		return ErrDestinationExists
	}
	destination.Namespace = "customer-" + customerID
	destination.UID = types.UID("uid-" + destination.Name)
	destination.Generation = 1
	destination.CreationTimestamp = metav1.NewTime(time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC))
	f.destinations[customerID] = append(f.destinations[customerID], *destination.DeepCopy())
	return nil
}

func (f *fakeDestinations) Update(_ context.Context, destination *v1alpha1.SnowflakeDestination) error {
	if f.changed > 0 {
		f.changed--
		return ErrDestinationChanged
	}
	customerID := strings.TrimPrefix(destination.Namespace, "customer-")
	i := f.index(customerID, destination.Name)
	if i < 0 {
		return errors.New("no such destination")
	}
	destination.Generation++
	f.destinations[customerID][i] = *destination.DeepCopy()
	return nil
}

func (f *fakeDestinations) Delete(_ context.Context, destination *v1alpha1.SnowflakeDestination) error {
	f.deleted = append(f.deleted, strings.TrimPrefix(destination.Namespace, "customer-")+"/"+destination.Name)
	return nil
}

func (f *fakeDestinations) RequestChecks(_ context.Context, destination *v1alpha1.SnowflakeDestination) (string, error) {
	customerID := strings.TrimPrefix(destination.Namespace, "customer-")
	i := f.index(customerID, destination.Name)
	if i < 0 {
		return "", errors.New("no such destination")
	}
	stored := &f.destinations[customerID][i]
	requested := "request-" + destination.Name
	stored.Annotations = map[string]string{v1alpha1.CheckRequestAnnotation: requested}
	destination.Annotations = stored.Annotations
	return requested, nil
}

func (f *fakeDestinations) RequestResync(_ context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error) {
	return f.request(destination, v1alpha1.ResyncRequestAnnotation, table)
}

func (f *fakeDestinations) RequestRowCheck(_ context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error) {
	return f.request(destination, v1alpha1.RowCheckRequestAnnotation, table)
}

func (f *fakeDestinations) request(destination *v1alpha1.SnowflakeDestination, annotation string, table cdc.Table) (string, error) {
	customerID := strings.TrimPrefix(destination.Namespace, "customer-")
	i := f.index(customerID, destination.Name)
	if i < 0 {
		return "", errors.New("no such destination")
	}
	stored := &f.destinations[customerID][i]
	requested := "2026-12-02T10:00:00Z"
	value, err := withRequest(stored.Annotations[annotation], stored.SourceTables(), table, requested)
	if err != nil {
		return "", err
	}
	if stored.Annotations == nil {
		stored.Annotations = map[string]string{}
	}
	stored.Annotations[annotation] = value
	destination.Annotations = maps.Clone(stored.Annotations)
	return requested, nil
}

// addWarehouse puts the destination warehouse of the source app, with ID
// w4r3h5, into ACME_ANALYTICS.APP, its checks passed and its tables
// merging.
func (f *fakeDestinations) addWarehouse(tables ...string) *v1alpha1.SnowflakeDestination {
	checkedAt := metav1.NewTime(time.Date(2026, 11, 29, 9, 5, 0, 0, time.UTC))
	destination := v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Name: "warehouse", Namespace: "customer-acme", UID: types.UID("uid-warehouse"), Generation: 1},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID: "w4r3h5", Source: "app", Account: "ACME-ANALYTICS", Database: "ACME_ANALYTICS", Schema: "APP", Warehouse: "CHANGEPORT_WH",
			Deletes: v1alpha1.DeletesMark, IntervalSeconds: 900, State: v1alpha1.StateRunning,
		},
		Status: v1alpha1.SnowflakeDestinationStatus{
			Phase: v1alpha1.DestinationPhaseMerging, PublicKey: f.key,
			Checks: &v1alpha1.DestinationChecks{Generation: 1, CheckedAt: checkedAt, Results: []v1alpha1.DestinationCheck{
				{Check: "reachable", Status: "pass", Message: "The account answers."},
			}},
			Conditions: []metav1.Condition{{
				Type: v1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: 1,
				Reason: v1alpha1.DestinationReasonMerging, Message: "The changes of 1 table merge every 15 minutes.",
			}},
		},
	}
	for _, table := range tables {
		schema, table, _ := strings.Cut(table, ".")
		destination.Spec.Tables = append(destination.Spec.Tables, v1alpha1.PostgresTable{Schema: schema, Name: table})
	}
	f.destinations["acme"] = append(f.destinations["acme"], destination)
	return &f.destinations["acme"][len(f.destinations["acme"])-1]
}

const newDestination = `{"name":"lake","source":"app","account":"https://acme-analytics.snowflakecomputing.com/","database":"acme_analytics",` +
	`"schema":"app_cdc","warehouse":"changeport_wh","tables":[{"schema":"public","name":"orders"},{"schema":"public","name":"customers"}]}`

func TestMembersReadDestinationsAndOnlyAdminsChangeThem(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	f.destinations.addWarehouse("public.orders")
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	for _, path := range []string{
		"/api/customer/destination-options", "/api/customer/destination-tables?source=app",
		"/api/customer/destinations", "/api/customer/destinations/warehouse",
	} {
		if status, body, _ := get(t, f.handler, path, member); status != 200 {
			t.Errorf("a member reading %s = %d %s, want 200", path, status, body)
		}
	}
	staff := f.signer.token(t, session{user: "user_6", org: staffOrg, role: "admin"})
	if status, body, _ := get(t, f.handler, "/api/customer/destinations", staff); status != 403 {
		t.Errorf("staff listing a customer's destinations = %d %s, want 403", status, body)
	}
	for name, token := range map[string]string{"a member": member, "staff": staff} {
		for _, r := range []struct{ method, path, body string }{
			{http.MethodPost, "/api/customer/destinations", newDestination},
			{http.MethodPatch, "/api/customer/destinations/warehouse", `{"state":"Stopped"}`},
			{http.MethodDelete, "/api/customer/destinations/warehouse?confirm=warehouse", ""},
			{http.MethodPost, "/api/customer/destinations/warehouse/checks", ""},
			{http.MethodPost, "/api/customer/destinations/warehouse/resyncs", `{"schema":"public","name":"orders"}`},
			{http.MethodPost, "/api/customer/destinations/warehouse/row-checks", `{"schema":"public","name":"orders"}`},
		} {
			status, body := send(t, f.handler, r.method, r.path, token, r.body)
			if status != 403 {
				t.Errorf("%s: %s %s = %d %s, want 403", name, r.method, r.path, status, body)
			}
			if name == "a member" && !strings.Contains(body, "Ask an admin of your organization to change Snowflake destinations.") {
				t.Errorf("%s: %s %s says %s", name, r.method, r.path, body)
			}
		}
	}
	stored := f.destinations.destinations["acme"]
	if len(stored) != 1 || len(f.destinations.deleted) != 0 || stored[0].Spec.State != v1alpha1.StateRunning || stored[0].Annotations != nil {
		t.Errorf("refused requests changed a destination: %+v", f.destinations)
	}
}

func TestDestinationOptions(t *testing.T) {
	f := newFixture(t)
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body, _ := get(t, f.handler, "/api/customer/destination-options", member)
	if status != 200 {
		t.Fatalf("GET /api/customer/destination-options = %d %s", status, body)
	}
	options := decode[api.DestinationOptions](t, body)
	if strings.Join(options.EgressAddresses, ",") != "203.0.113.10,203.0.113.11" || options.DefaultIntervalSeconds != 900 ||
		options.MaxTables != 200 || options.MaxNameLength != 40 || len(options.Paces) != 5 || options.Streaming.CreditsPerMonth != 900 {
		t.Errorf("options %+v", options)
	}
	if first := options.Paces[0]; first.IntervalSeconds != 300 || first.Label != "Every 5 minutes" || first.CreditsPerMonth != 150 {
		t.Errorf("the first pace %+v", first)
	}
}

// The table picker gives each of the source's tables its warehouse table,
// and why it cannot land, if it cannot.
func TestTheTablePickerSaysWhereEachTableLands(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "auth.users", "public.users", "public._changeport_audit", "public.order-items")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body, _ := get(t, f.handler, "/api/customer/destination-tables?source=app", admin)
	if status != 200 {
		t.Fatalf("the picker = %d %s", status, body)
	}
	var got []string
	for _, table := range decode[api.DestinationTableList](t, body).Tables {
		line := table.Schema + "." + table.Name + " " + table.WarehouseTable
		if table.SharesWarehouseTableWith != nil {
			line += ", as " + strings.Join(*table.SharesWarehouseTableWith, ", ")
		}
		if !table.Available {
			line += ": " + *table.Reason
		}
		got = append(got, line)
	}
	want := []string{
		"public.orders ORDERS",
		"auth.users USERS, as public.users",
		"public.users USERS, as auth.users",
		"public._changeport_audit _CHANGEPORT_AUDIT: Names starting with _CHANGEPORT_ are Changeport's own.",
		"public.order-items order-items",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the picker\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if status, body, _ := get(t, f.handler, "/api/customer/destination-tables?source=shop", admin); status != 400 || !strings.Contains(body, "There is no source shop.") {
		t.Errorf("the picker of a source that does not exist = %d %s, want 400", status, body)
	}
}

func TestAdminsCreateDestinationsWithTheirSetupSQL(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, newDestination)
	if status != 201 {
		t.Fatalf("creating a destination = %d %s", status, body)
	}
	created := decode[api.Destination](t, body)
	names, err := snowflake.NamesFor("lake", created.Id)
	if err != nil {
		t.Fatal(err)
	}
	if created.Account != "ACME-ANALYTICS" || created.Database != "ACME_ANALYTICS" || created.Schema != "APP_CDC" || created.Warehouse != "CHANGEPORT_WH" ||
		created.User != names.User || created.Role != names.Role || created.IntervalSeconds != 900 || created.State != api.DestinationStateRunning ||
		created.Deletes != api.Mark || created.Phase != v1alpha1.PhasePending || created.Ready || !created.Checking || created.Checks != nil {
		t.Errorf("created %+v", created)
	}
	if len(created.Tables) != 2 || *created.Tables[1].WarehouseTable != "CUSTOMERS" || created.Tables[1].State != api.DestinationTableStatusStatePending {
		t.Errorf("the tables %+v", created.Tables)
	}
	// The answer waited for the key, and holds the setup SQL with it.
	if created.PublicKey == nil || *created.PublicKey != testPublicKey() || created.Setup == nil || created.SetupMessage != nil {
		t.Fatalf("no setup SQL: %+v", created)
	}
	for _, want := range []string{
		`CREATE USER IF NOT EXISTS "` + names.User + `" TYPE = SERVICE;`,
		`ALLOWED_IP_LIST = ('203.0.113.10', '203.0.113.11')`,
		`GRANT USAGE, CREATE TABLE ON SCHEMA "ACME_ANALYTICS"."APP_CDC"`,
		"RSA_PUBLIC_KEY = '" + testPublicKey() + "'",
	} {
		if !strings.Contains(created.Setup.Sql, want) {
			t.Errorf("the setup SQL has no %s:\n%s", want, created.Setup.Sql)
		}
	}
	if len(created.Setup.Steps) != 1 || !strings.Contains(created.Setup.Steps[0], "ACCOUNTADMIN") {
		t.Errorf("the steps %v", created.Setup.Steps)
	}
	stored := f.destinations.destinations["acme"]
	if len(stored) != 1 || snowflake.ValidateID(stored[0].Spec.ID) != nil || stored[0].Spec.Source != "app" || len(stored[0].Spec.Tables) != 2 {
		t.Errorf("stored %+v", stored)
	}
	if !strings.Contains(f.log.String(), `"msg":"destination created","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"lake","source":"app","source_kind":"postgres","account":"ACME-ANALYTICS"`) {
		t.Errorf("no audit line for the creation in %s", f.log.String())
	}

	// A second destination of the source into another schema, a table at
	// a time, at a pace of its own.
	f.destinations.key = ""
	second := strings.NewReplacer(`"name":"lake"`, `"name":"lake-hourly"`, `"schema":"app_cdc"`, `"schema":"hourly"`,
		`,{"schema":"public","name":"customers"}]}`, `],"intervalSeconds":3600}`).Replace(newDestination)
	status, body = send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, second)
	if status != 201 {
		t.Fatalf("creating a second destination = %d %s", status, body)
	}
	// Its key is late: the page asks again.
	if hourly := decode[api.Destination](t, body); hourly.IntervalSeconds != 3600 || hourly.Setup != nil || hourly.SetupMessage == nil ||
		!strings.Contains(*hourly.SetupMessage, "Waiting for the destination's key") {
		t.Errorf("created %+v", hourly)
	}

	streaming := strings.NewReplacer(`"name":"lake"`, `"name":"lake-live"`, `"schema":"app_cdc"`, `"schema":"live"`, `]}`, `],"mode":"Streaming"}`).Replace(newDestination)
	status, body = send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, streaming)
	if live := decode[api.Destination](t, body); status != 201 || live.Mode != api.DestinationModeStreaming || live.IntervalSeconds != 900 {
		t.Errorf("creating a streaming destination = %d %s", status, body)
	}
	if !strings.Contains(f.log.String(), `"tables":2,"mode":"Streaming","interval_seconds":900`) {
		t.Errorf("no audit line of the mode in %s", f.log.String())
	}
}

// A destination keeps its pace while it streams, for when it is in batch
// again.
func TestADestinationSwitchesBetweenStreamingAndBatch(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders")
	f.destinations.addWarehouse("public.orders").Spec.IntervalSeconds = 3600
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	if _, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin); decode[api.Destination](t, body).Mode != api.DestinationModeBatch {
		t.Errorf("a destination without a mode is not in batch: %s", body)
	}
	for _, step := range []struct {
		change   string
		mode     api.DestinationMode
		interval int32
		audit    string
	}{
		{`{"mode":"Streaming"}`, api.DestinationModeStreaming, 3600, `"destination":"warehouse","mode":"Streaming"}`},
		{`{"mode":"Batch"}`, api.DestinationModeBatch, 3600, `"destination":"warehouse","mode":"Batch"}`},
		{`{"mode":"Streaming"}`, api.DestinationModeStreaming, 3600, ""},
		{`{"mode":"Batch","intervalSeconds":300}`, api.DestinationModeBatch, 300, `"mode":"Batch","interval_seconds":300}`},
	} {
		status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, step.change)
		stored := f.destinations.destinations["acme"][0].Spec
		if got := decode[api.Destination](t, body); status != 200 || got.Mode != step.mode || got.IntervalSeconds != step.interval ||
			stored.Mode != string(step.mode) || stored.IntervalSeconds != step.interval {
			t.Errorf("%s = %d %s, stored %q every %d s; want %s every %d s", step.change, status, body, stored.Mode, stored.IntervalSeconds, step.mode, step.interval)
		}
		if !strings.Contains(f.log.String(), step.audit) {
			t.Errorf("no audit line with %s in %s", step.audit, f.log.String())
		}
	}
}

func TestCreatingADestinationSaysWhatIsWrong(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers", "auth.orders")
	f.destinations.addWarehouse("public.orders")
	other := f.destinations.addWarehouse("public.orders")
	other.Name, other.Spec.Source, other.Spec.Schema = "billing", "billing", "BILLING"
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	with := func(old, new string) string {
		if !strings.Contains(newDestination, old) {
			t.Fatalf("the request has no %s", old)
		}
		return strings.Replace(newDestination, old, new, 1)
	}
	for _, tt := range []struct {
		name, body   string
		status       int
		field, cause string
	}{
		{"a name", with(`"name":"lake"`, `"name":"Lake"`), 400, "name", "Use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit."},
		{"a long name", with(`"name":"lake"`, `"name":"`+strings.Repeat("a", 41)+`"`), 400, "name", "Use at most 40 characters."},
		{"an existing name", with(`"name":"lake"`, `"name":"warehouse"`), 400, "name", "A destination named warehouse exists."},
		{"no source", with(`"source":"app"`, `"source":"shop"`), 400, "source", "There is no source shop."},
		{"an account locator", with(`"account":"https://acme-analytics.snowflakecomputing.com/"`, `"account":"xy12345.us-east-1"`), 400, "account", "an account locator, such as XY12345.us-east-1, does not work."},
		{"no database", with(`"database":"acme_analytics"`, `"database":" "`), 400, "database", "Enter the database."},
		{"a quoted schema", with(`"schema":"app_cdc"`, `"schema":"\"App\""`), 400, "schema", "The schema: use letters, digits, underscores and dollar signs, starting with a letter or underscore."},
		{"no warehouse", with(`"warehouse":"changeport_wh"`, `"warehouse":""`), 400, "warehouse", "Enter the warehouse."},
		{"no tables", with(`[{"schema":"public","name":"orders"},{"schema":"public","name":"customers"}]`, `[]`), 400, "tables", "Choose at least one table."},
		{"a table twice", with(`{"schema":"public","name":"customers"}`, `{"schema":"public","name":"orders"}`), 400, "tables", "Choose each table once; public.orders is there twice."},
		{"a table not synced", with(`"customers"`, `"invoices"`), 400, "tables", "public.invoices: the source app does not sync it; add it to the source first."},
		{"a long account", with(`"account":"https://acme-analytics.snowflakecomputing.com/"`, `"account":"ACME-`+strings.Repeat("A", 255)+`"`), 400, "account", "Use at most 255 characters."},
		{
			"two tables of one name", with(`{"schema":"public","name":"customers"}`, `{"schema":"auth","name":"orders"}`), 400, "tables",
			"auth.orders: its warehouse table ORDERS would be table public.orders's too; deliver one of them in another destination, to another schema.",
		},
		{"a pace", with(`]}`, `],"intervalSeconds":120}`), 400, "intervalSeconds", "Choose one of the paces, from every 5 minutes to once a day."},
		{"a mode", with(`]}`, `],"mode":"Fast"}`), 400, "mode", "Choose Batch or Streaming."},
		{
			"the source's schema", with(`"schema":"app_cdc"`, `"schema":"app"`), 409, "",
			"The destination warehouse already delivers the source app into ACME_ANALYTICS.APP. Add the tables to it, or deliver them to another schema.",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, tt.body)
			p := decode[api.Problem](t, body)
			if status != tt.status || p.Detail == nil || !strings.HasSuffix(*p.Detail, tt.cause) || tt.field != "" && (p.Field == nil || *p.Field != tt.field) {
				t.Errorf("= %d %s, want %d about %s: %s", status, body, tt.status, tt.field, tt.cause)
			}
		})
	}
	// Another source's destination delivers into the warehouse table.
	f.sources.addApp("public.orders").Name = "shop"
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin,
		strings.NewReplacer(`"source":"app"`, `"source":"shop"`, `"schema":"app_cdc"`, `"schema":"billing"`, `,{"schema":"public","name":"customers"}`, "").Replace(newDestination))
	if want := "public.orders: the destination billing already delivers into its warehouse table ACME_ANALYTICS.BILLING.ORDERS; deliver it to another schema."; status != 409 || !strings.Contains(body, want) {
		t.Errorf("into another destination's table = %d %s, want 409: %s", status, body, want)
	}
	if len(f.destinations.destinations["acme"]) != 2 {
		t.Errorf("a refused request created a destination: %+v", f.destinations.destinations["acme"])
	}
}

// A destination's status, as the controller and the sink write it.
func TestADestinationSaysHowFarEachTableIs(t *testing.T) {
	f := newFixture(t)
	app := f.sources.addApp("public.orders", "public.customers")
	app.Status.Slot = &v1alpha1.SlotStatus{CheckedAt: metav1.Now()}
	app.Status.Tables = []v1alpha1.TableStatus{
		{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotDone, Copied: true},
		{Schema: "public", Name: "customers", Snapshot: v1alpha1.SnapshotDone, Copied: true},
	}
	destination := f.destinations.addWarehouse("public.orders", "public.customers")
	merged := metav1.NewTime(time.Date(2026, 11, 29, 9, 30, 0, 0, time.UTC))
	destination.Status.Tables = []v1alpha1.DestinationTableStatus{
		{Schema: "public", Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableMerging, RowsMerged: 1200, LatestChangeAt: &merged},
		{
			Schema: "public", Name: "customers", WarehouseTable: "CUSTOMERS", State: v1alpha1.TableStopped,
			Message: "Its column AMOUNT is NUMBER(10,2) in the warehouse table and now TEXT in the source table, which Snowflake cannot change in place: resync the table.",
		},
	}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	status, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", member)
	if status != 200 {
		t.Fatalf("GET = %d %s", status, body)
	}
	got := decode[api.Destination](t, body)
	if !got.Ready || got.Phase != v1alpha1.DestinationPhaseMerging || got.Checking || got.Checks == nil || !got.Checks.Ok ||
		len(got.Checks.Results) != 1 || got.Checks.Results[0].Status != api.Pass || got.Setup == nil {
		t.Errorf("the destination %+v", got)
	}
	orders, customers := got.Tables[0], got.Tables[1]
	if orders.State != api.DestinationTableStatusStateMerging || orders.RowsMerged != 1200 || !orders.LatestChangeAt.Equal(merged.Time) || orders.Message != nil ||
		orders.Delivery == nil || orders.Delivery.State != api.TableDeliveryStateWaiting || orders.Delivery.Waiting == nil || *orders.Delivery.Waiting != 240 ||
		orders.Delivery.CaughtUpAt == nil || !orders.Delivery.CaughtUpAt.Equal(fakeCaughtUp) {
		t.Errorf("orders %+v", orders)
	}
	// Its state says that it stopped, so nothing says how far it is.
	if customers.State != api.DestinationTableStatusStateStopped || customers.Message == nil || !strings.HasSuffix(*customers.Message, "resync the table.") ||
		customers.Delivery != nil {
		t.Errorf("customers %+v", customers)
	}
	if status, body, _ := get(t, f.handler, "/api/customer/destinations", member); status != 200 || len(decode[api.DestinationList](t, body).Destinations) != 1 {
		t.Errorf("the list = %d %s", status, body)
	}
	// Past its pace and the customer's own threshold, orders is late.
	destination.Spec.IntervalSeconds = 60
	thresholds := v1alpha1.DefaultAlertSettings
	thresholds.DestinationBehind.Seconds = 60
	f.alertSettings.settings["acme"] = &v1alpha1.AlertSettings{Spec: thresholds}
	if _, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", member); decode[api.Destination](t, body).Tables[0].Delivery.State != api.TableDeliveryStateLate {
		t.Errorf("5 minutes after orders caught up, at a pace of a minute and a threshold of another, it is not late: %s", body)
	}
	// A destination of the name made after orders caught up is another's.
	destination.CreationTimestamp = metav1.NewTime(fakeCaughtUp.Add(time.Minute))
	if _, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", member); decode[api.Destination](t, body).Tables[0].Delivery.CaughtUpAt != nil {
		t.Errorf("a new destination of the name has its tables caught up at an earlier one's time: %s", body)
	}
	if status, body, _ := get(t, f.handler, "/api/customer/destinations/lake", member); status != 404 || !strings.Contains(body, "There is no Snowflake destination lake.") {
		t.Errorf("a destination that does not exist = %d %s", status, body)
	}
}

func TestAdminsChangeDestinations(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	f.destinations.addWarehouse("public.orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	change := `{"tables":[{"schema":"public","name":"orders"},{"schema":"public","name":"customers"}],"warehouse":"analytics_wh","intervalSeconds":3600,"state":"Stopped"}`
	status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, change)
	if status != 200 {
		t.Fatalf("changing = %d %s", status, body)
	}
	changed := decode[api.Destination](t, body)
	if len(changed.Tables) != 2 || changed.Warehouse != "ANALYTICS_WH" || changed.IntervalSeconds != 3600 || changed.State != api.DestinationStateStopped {
		t.Errorf("changed %+v", changed)
	}
	// The checks ran for the destination before it changed; a stopped
	// destination is not checked.
	if changed.Checking || changed.Checks == nil || changed.Checks.Ok {
		t.Errorf("the checks %+v, checking %v", changed.Checks, changed.Checking)
	}
	if stored := f.destinations.destinations["acme"][0].Spec; stored.Warehouse != "ANALYTICS_WH" || stored.State != v1alpha1.StateStopped || len(stored.Tables) != 2 {
		t.Errorf("stored %+v", stored)
	}
	if !strings.Contains(f.log.String(), `"msg":"destination changed","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"warehouse","tables":2,"warehouse":"ANALYTICS_WH","interval_seconds":3600,"state":"Stopped"`) {
		t.Errorf("no audit line for the change in %s", f.log.String())
	}
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, `{"state":"Running"}`); status != 200 ||
		decode[api.Destination](t, body).State != api.DestinationStateRunning || !decode[api.Destination](t, body).Checking {
		t.Errorf("resuming = %d %s, want it running, its checks due", status, body)
	}

	for _, tt := range []struct {
		name, body string
		status     int
		cause      string
	}{
		{"no tables", `{"tables":[]}`, 400, "Choose at least one table."},
		{"a table not synced", `{"tables":[{"schema":"public","name":"invoices"}]}`, 400, "public.invoices: the source app does not sync it; add it to the source first."},
		{"a warehouse", `{"warehouse":"analytics-wh"}`, 400, "The warehouse: use letters, digits, underscores and dollar signs, starting with a letter or underscore."},
		{"a pace", `{"intervalSeconds":0}`, 400, "Choose one of the paces, from every 5 minutes to once a day."},
		{"the pace streaming replaced", `{"intervalSeconds":60}`, 400, "Choose one of the paces, from every 5 minutes to once a day."},
		{"a mode", `{"mode":"Fast"}`, 400, "Choose Batch or Streaming."},
		{"a state", `{"state":"Paused"}`, 400, "Choose Running or Stopped."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, tt.body); status != tt.status || !strings.Contains(body, tt.cause) {
				t.Errorf("= %d %s, want %d: %s", status, body, tt.status, tt.cause)
			}
		})
	}
	// The status changes as tables merge, which the change makes again.
	f.destinations.changed = 2
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, `{"intervalSeconds":21600}`); status != 200 ||
		f.destinations.destinations["acme"][0].Spec.IntervalSeconds != 21600 {
		t.Errorf("a destination changed meanwhile = %d %s, want it changed", status, body)
	}
	f.destinations.changed = changeAttempts
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, `{"intervalSeconds":300}`); status != 409 || !strings.Contains(body, "changed meanwhile") {
		t.Errorf("a destination that keeps changing = %d %s, want 409", status, body)
	}
	f.destinations.changed = 0
	f.destinations.destinations["acme"][0].DeletionTimestamp = &metav1.Time{Time: time.Now()}
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/destinations/warehouse", admin, `{"intervalSeconds":300}`); status != 409 || !strings.Contains(body, "A deleted destination cannot change.") {
		t.Errorf("changing a deleted destination = %d %s, want 409", status, body)
	}
}

func TestAdminsDeleteDestinationsAndGetTheCleanupSQL(t *testing.T) {
	f := newFixture(t)
	f.destinations.addWarehouse("public.orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/destinations/warehouse?confirm=wh", admin, ""); status != 400 || !strings.Contains(body, "Type the destination's name to delete it.") {
		t.Errorf("deleting without the name = %d %s, want 400", status, body)
	}
	status, body := send(t, f.handler, http.MethodDelete, "/api/customer/destinations/warehouse?confirm=warehouse", admin, "")
	if status != 200 {
		t.Fatalf("deleting = %d %s", status, body)
	}
	cleanup := decode[api.DestinationDeleted](t, body).Cleanup
	for _, want := range []string{`DROP USER IF EXISTS "CHANGEPORT_WAREHOUSE_W4R3H5";`, `DROP TABLE IF EXISTS "ACME_ANALYTICS"."APP"."_CHANGEPORT_OFFSETS_WAREHOUSE_W4R3H5_` + snowflake.TableKey("ORDERS") + `";`} {
		if !strings.Contains(cleanup.Sql, want) {
			t.Errorf("the cleanup SQL has no %s:\n%s", want, cleanup.Sql)
		}
	}
	if !slices.ContainsFunc(cleanup.Steps, func(step string) bool {
		return strings.Contains(step, "The warehouse tables stay in ACME_ANALYTICS.APP")
	}) {
		t.Errorf("the steps %v", cleanup.Steps)
	}
	if !slices.Equal(f.destinations.deleted, []string{"acme/warehouse"}) {
		t.Errorf("deleted %v", f.destinations.deleted)
	}
	if !strings.Contains(f.log.String(), `"msg":"destination deleted","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"warehouse"`) {
		t.Errorf("no audit line for the deletion in %s", f.log.String())
	}
	if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/destinations/lake?confirm=lake", admin, ""); status != 404 {
		t.Errorf("deleting a destination that does not exist = %d %s, want 404", status, body)
	}
}

// An admin asks for a table's resync, which the destination's sink answers;
// the table says how far it is, with the source's progress while it copies
// the table again.
func TestAdminsResyncATable(t *testing.T) {
	f := newFixture(t)
	source := f.sources.addApp("public.orders", "public.customers", "public.missed")
	destination := f.destinations.addWarehouse("public.orders", "public.customers", "public.missed")
	destination.Status.Tables = []v1alpha1.DestinationTableStatus{
		{Schema: "public", Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableMerging},
		{Schema: "public", Name: "customers", WarehouseTable: "CUSTOMERS", State: v1alpha1.TableRefused, Message: "Its warehouse table is another's."},
		{
			Schema: "public", Name: "missed", WarehouseTable: "MISSED", State: v1alpha1.TableRefused, Message: "It missed changes: resync the table.",
			MissedChangesSince: &metav1.Time{Time: time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)},
		},
	}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	tableOf := func(body, name string) api.DestinationTableStatus {
		t.Helper()
		for _, table := range decode[api.Destination](t, body).Tables {
			if table.Name == name {
				return table
			}
		}
		t.Fatalf("no table %s in %s", name, body)
		return api.DestinationTableStatus{}
	}
	_, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if orders, customers, missed := tableOf(body, "orders"), tableOf(body, "customers"), tableOf(body, "missed"); !orders.Resyncable || customers.Resyncable || !missed.Resyncable || orders.Resync != nil {
		t.Errorf("resyncable: orders %+v, customers %+v, missed %+v", orders, customers, missed)
	}

	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/resyncs", admin, `{"schema":"public","name":"orders"}`)
	if status != 202 {
		t.Fatalf("resyncing = %d %s, want 202", status, body)
	}
	if resync := tableOf(body, "orders").Resync; resync == nil || resync.State != api.TableResyncStateRequested || resync.RequestedAt == nil || !resync.RequestedAt.Equal(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("the requested resync %+v", resync)
	}
	if !strings.Contains(f.log.String(), `"msg":"table resync requested","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"warehouse","table":"public.orders"`) {
		t.Errorf("no audit line for the request in %s", f.log.String())
	}
	// The table that missed changes resyncs too, keeping orders' request.
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/resyncs", admin, `{"schema":"public","name":"missed"}`); status != 202 {
		t.Errorf("resyncing the table that missed changes = %d %s, want 202", status, body)
	}
	if got, want := destination.Annotations[v1alpha1.ResyncRequestAnnotation], `{"public.missed":"2026-12-02T10:00:00Z","public.orders":"2026-12-02T10:00:00Z"}`; got != want {
		t.Errorf("the requests %s, want %s", got, want)
	}

	// The sink copies, while the source copies the table again for it.
	destination.Status.Tables[0].Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-02T10:00:00Z", Attempt: "A1B2C3D4", State: v1alpha1.ResyncCopying}
	source.Status.Tables = []v1alpha1.TableStatus{{Schema: "public", Name: "orders", Snapshot: v1alpha1.SnapshotRunning, Resyncs: []string{"warehouse/A1B2C3D4"}, RowsCopied: 1200, RowsEstimated: 5000}}
	_, body, _ = get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if resync := tableOf(body, "orders").Resync; resync == nil || resync.State != api.TableResyncStateCopying || resync.RowsCopied == nil || *resync.RowsCopied != 1200 || *resync.RowsEstimated != 5000 {
		t.Errorf("the copying resync %+v", resync)
	}
	source.Status.Tables[0].Snapshot, source.Status.Tables[0].RowsCopied = v1alpha1.SnapshotDone, 5000
	_, body, _ = get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if resync := tableOf(body, "orders").Resync; resync == nil || resync.Message == nil || !strings.HasPrefix(*resync.Message, "The source copied the table; the copy catches up") {
		t.Errorf("the resync once the source copied the table %+v", resync)
	}
	finished := metav1.NewTime(time.Date(2026, 12, 2, 10, 30, 0, 0, time.UTC))
	destination.Status.Tables[0].Resync = &v1alpha1.TableResync{RequestedAt: "2026-12-02T10:00:00Z", State: v1alpha1.ResyncDone, FinishedAt: &finished}
	_, body, _ = get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if resync := tableOf(body, "orders").Resync; resync == nil || resync.State != api.TableResyncStateDone || resync.FinishedAt == nil || !resync.FinishedAt.Equal(finished.Time) || resync.Automatic {
		t.Errorf("the done resync %+v", resync)
	}

	for _, refused := range []struct {
		table  string
		change func()
		status int
		says   string
	}{
		{"customers", func() {}, 400, "The table is refused: Its warehouse table is another's."},
		{"invoices", func() {}, 400, "The destination does not deliver the table public.invoices."},
		{"orders", func() { source.Spec.Tables = source.Spec.Tables[1:] }, 400, "The source app does not sync the table public.orders; add it to the source first."},
		{"orders", func() { destination.Spec.State = v1alpha1.StateStopped }, 409, "A stopped destination does not resync its tables; run it first."},
	} {
		refused.change()
		status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/resyncs", admin, `{"schema":"public","name":"`+refused.table+`"}`)
		if status != refused.status || !strings.Contains(body, refused.says) {
			t.Errorf("resyncing %s = %d %s, want %d saying %q", refused.table, status, body, refused.status, refused.says)
		}
	}
}

func TestAdminsHaveATablesRowsCounted(t *testing.T) {
	f := newFixture(t)
	source := f.sources.addApp("public.orders", "public.customers")
	source.Status.Tables = []v1alpha1.TableStatus{{Schema: "public", Name: "orders", Copied: true}, {Schema: "public", Name: "customers", Copied: true}}
	destination := f.destinations.addWarehouse("public.orders", "public.customers")
	destination.Status.Conditions = append(destination.Status.Conditions, metav1.Condition{Type: v1alpha1.ConditionChecked, Status: metav1.ConditionTrue, ObservedGeneration: 1})
	at := func(hour int) *metav1.Time {
		return &metav1.Time{Time: time.Date(2026, 12, 1, hour, 0, 0, 0, time.UTC)}
	}
	destination.Status.Tables = []v1alpha1.DestinationTableStatus{
		{Schema: "public", Name: "orders", WarehouseTable: "ORDERS", State: v1alpha1.TableMerging, RowCheck: &v1alpha1.TableRowCheck{
			Result: v1alpha1.RowCheckDiffers, Postgres: 100, Snowflake: 103, Known: 5, KnownSince: at(1), CheckedAt: at(3), MatchedAt: at(0), FoundAt: at(2),
			SavedTable: "_CHANGEPORT_COUNTED_A1", RequestedAt: "r1", NotChecked: "The password is wrong.",
			Ranges: []v1alpha1.RowCheckRange{{To: "40", Postgres: 50, Snowflake: 48}, {After: "40", Postgres: 50, Snowflake: 55}},
		}},
		{Schema: "public", Name: "customers", WarehouseTable: "CUSTOMERS", State: v1alpha1.TableMerging},
	}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	tables := func(body string) (orders, customers api.DestinationTableStatus) {
		t.Helper()
		d := decode[api.Destination](t, body)
		return d.Tables[0], d.Tables[1]
	}
	_, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	orders, customers := tables(body)
	want := api.TableRowCheck{
		Result: ptr.To(api.Differs), PostgresRows: ptr.To[int64](100), SnowflakeRows: ptr.To[int64](103), DifferenceRows: ptr.To[int64](-2),
		KnownRows: ptr.To[int64](5), KnownSince: ptr.To(at(1).Time), CheckedAt: ptr.To(at(3).Time), MatchedAt: ptr.To(at(0).Time),
		SavedTable: ptr.To("_CHANGEPORT_COUNTED_A1"), SavedUntil: ptr.To(at(2).AddDate(0, 0, 14)), NotChecked: ptr.To("The password is wrong."),
		Ranges: &[]api.RowCheckRange{{To: ptr.To("40"), PostgresRows: 50, SnowflakeRows: 48}, {After: ptr.To("40"), PostgresRows: 50, SnowflakeRows: 55}},
	}
	if !orders.Checkable || orders.RowCheck == nil || !reflect.DeepEqual(*orders.RowCheck, want) {
		t.Errorf("orders' row check %+v, want %+v", orders.RowCheck, want)
	}
	if !customers.Checkable || customers.RowCheck == nil || *customers.RowCheck != (api.TableRowCheck{}) {
		t.Errorf("the row check of a table not checked yet %+v", customers.RowCheck)
	}

	path := "/api/customer/destinations/warehouse/row-checks"
	for _, name := range []string{"customers", "orders", "orders"} {
		if status, body := send(t, f.handler, http.MethodPost, path, admin, `{"schema":"public","name":"`+name+`"}`); status != 202 {
			t.Fatalf("checking %s = %d %s, want 202", name, status, body)
		} else if name == "orders" {
			if orders, customers := tables(body); *orders.RowCheck.Running != api.TableRowCheckRunningRequested || *customers.RowCheck.Running != api.TableRowCheckRunningRequested || *orders.RowCheck.DifferenceRows != -2 {
				t.Errorf("the requested checks %+v %+v", orders.RowCheck, customers.RowCheck)
			}
		}
	}
	if got, want := destination.Annotations[v1alpha1.RowCheckRequestAnnotation], `{"public.customers":"2026-12-02T10:00:00Z","public.orders":"2026-12-02T10:00:00Z"}`; got != want {
		t.Errorf("the requests %s, want %s", got, want)
	}
	if !strings.Contains(f.log.String(), `"msg":"table row check requested","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"warehouse","table":"public.orders"`) {
		t.Errorf("no audit line for the request in %s", f.log.String())
	}
	check := destination.Status.Tables[0].RowCheck
	check.RequestedAt, check.Running, check.Percent, check.NotChecked = "2026-12-02T10:00:00Z", v1alpha1.RowCheckCounting, 40, ""
	_, body, _ = get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if orders, _ := tables(body); *orders.RowCheck.Running != api.TableRowCheckRunningCounting || *orders.RowCheck.Percent != 40 || *orders.RowCheck.Result != api.Differs {
		t.Errorf("the running check %+v", orders.RowCheck)
	}

	table, stored := &destination.Status.Tables[0], *destination.Status.Tables[0].DeepCopy()
	for _, refused := range []struct {
		name   string
		change func()
		status int
		says   string
	}{
		{"invoices", func() {}, 400, "The destination does not deliver the table public.invoices."},
		{"orders", func() { table.State, table.Message = v1alpha1.TableStopped, "Its column changed." }, 409, "The table is stopped: Its column changed."},
		{"orders", func() { table.State = v1alpha1.TableLoading }, 409, "The table is still being copied; its rows are counted once it is."},
		{"orders", func() { table.Resync = &v1alpha1.TableResync{RequestedAt: "r1", State: v1alpha1.ResyncCopying} }, 409, "The table is being resynced; its rows are counted once it is."},
		{"orders", func() { source.Spec.State = v1alpha1.StateStopped }, 409, "The source app is paused; resume it first."},
		{"orders", func() {
			source.Spec.State = v1alpha1.StateRunning
			destination.Status.Conditions = destination.Status.Conditions[:1]
		}, 409, "The destination counts its tables' rows once it runs."},
		{"orders", func() { destination.Spec.State = v1alpha1.StateStopped }, 409, "A stopped destination does not count its tables' rows; run it first."},
	} {
		stored.DeepCopyInto(table)
		refused.change()
		status, body := send(t, f.handler, http.MethodPost, path, admin, `{"schema":"public","name":"`+refused.name+`"}`)
		if status != refused.status || !strings.Contains(body, refused.says) {
			t.Errorf("checking %s = %d %s, want %d saying %q", refused.name, status, body, refused.status, refused.says)
		}
	}
	// What a stopped destination's sink will not start does not show as
	// under way.
	check = destination.Status.Tables[0].RowCheck
	check.Running, check.RequestedAt = "", "r1"
	_, body, _ = get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	if orders, _ := tables(body); orders.Checkable || orders.RowCheck.Running != nil {
		t.Errorf("a stopped destination's table %+v %+v", orders.Checkable, orders.RowCheck)
	}
}

func TestACustomSourcesTopicHasNoRowCheck(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	f.destinations.addShopLake("orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/shop-lake/row-checks", admin, `{"schema":"","name":"orders"}`)
	if status != 400 || !strings.Contains(body, "A custom source has no database whose rows Changeport could count.") {
		t.Errorf("checking a topic = %d %s, want 400", status, body)
	}
	_, body, _ = get(t, f.handler, "/api/customer/destinations/shop-lake", admin)
	if table := decode[api.Destination](t, body).Tables[0]; table.Checkable || table.RowCheck != nil {
		t.Errorf("the topic %+v", table)
	}
}

func TestResyncRequestsKeepOnlyTheDestinationsTables(t *testing.T) {
	tables := []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "public", Name: "customers"}}
	for _, c := range []struct{ before, want string }{
		{"", `{"public.orders":"now"}`},
		{"not json", `{"public.orders":"now"}`},
		{`{"public.customers":"then","public.gone":"then","public.orders":"then"}`, `{"public.customers":"then","public.orders":"now"}`},
	} {
		got, err := withRequest(c.before, tables, cdc.Table{Schema: "public", Name: "orders"}, "now")
		if err != nil || got != c.want {
			t.Errorf("%q: %s %v, want %s", c.before, got, err, c.want)
		}
	}
}

// The console asks the controller for the checks, which it cannot run: only
// the controller and the sink read the key.
func TestAdminsAskForADestinationsChecks(t *testing.T) {
	f := newFixture(t)
	destination := f.destinations.addWarehouse("public.orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/checks", admin, "")
	if status != 202 || !decode[api.Destination](t, body).Checking {
		t.Fatalf("asking for the checks = %d %s, want 202, checking", status, body)
	}
	if got := f.destinations.destinations["acme"][0].Annotations[v1alpha1.CheckRequestAnnotation]; got != "request-warehouse" {
		t.Errorf("the request %q", got)
	}
	if !strings.Contains(f.log.String(), `"msg":"destination checks requested","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","destination":"warehouse"`) {
		t.Errorf("no audit line for the request in %s", f.log.String())
	}
	// The controller answers the request.
	destination.Status.Checks.RequestedAt = "request-warehouse"
	if status, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin); status != 200 || decode[api.Destination](t, body).Checking {
		t.Errorf("once the checks answered = %d %s, want them done", status, body)
	}
	destination.Spec.State = v1alpha1.StateStopped
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/checks", admin, ""); status != 409 || !strings.Contains(body, "A stopped destination is not checked") {
		t.Errorf("checking a stopped destination = %d %s, want 409", status, body)
	}
}

// Without the addresses Changeport signs in from, which the network policy
// allows, there is no setup SQL, and the destination says so.
func TestNoSetupSQLWithoutTheEgressAddresses(t *testing.T) {
	f := newFixture(t)
	f.destinations.addWarehouse("public.orders")
	f.server.egress, f.server.egressNetworks = nil, nil
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin)
	got := decode[api.Destination](t, body)
	if status != 200 || got.Setup != nil || got.SetupMessage == nil || !strings.Contains(*got.SetupMessage, "does not know the addresses it signs in from") {
		t.Errorf("= %d %+v", status, got)
	}
}

// The console asks for checks the controller runs, and says it waits for
// none it will not: of a destination refused, or waiting for its source.
func TestNoChecksAreDueThatTheControllerWillNotRun(t *testing.T) {
	f := newFixture(t)
	destination := f.destinations.addWarehouse("public.orders")
	destination.Generation = 2
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	for reason, message := range map[string]string{
		v1alpha1.DestinationReasonRefused:          "The destination lake already delivers the source app into ACME_ANALYTICS.APP. Add the tables to it, or deliver them to another schema.",
		v1alpha1.DestinationReasonWaitingForSource: "The source app does not exist.",
	} {
		ready := &destination.Status.Conditions[0]
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, reason, message
		if status, body, _ := get(t, f.handler, "/api/customer/destinations/warehouse", admin); status != 200 || decode[api.Destination](t, body).Checking {
			t.Errorf("%s: = %d %s, want no checks due", reason, status, body)
		}
		if status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations/warehouse/checks", admin, ""); status != 409 || !strings.Contains(body, message) {
			t.Errorf("%s: asking for the checks = %d %s, want 409: %s", reason, status, body, message)
		}
	}
}

// A destination's key may come after a few reads: the creation waits for
// it.
func TestCreatingADestinationWaitsForItsKey(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	f.destinations.keyAfter = 3
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, newDestination)
	if created := decode[api.Destination](t, body); status != 201 || created.Setup == nil || f.destinations.reads < 4 {
		t.Errorf("= %d %+v after %d reads, want the setup SQL", status, created, f.destinations.reads)
	}
}

// Of two destinations into a schema, the console refuses what the
// controller would, and no more: a refused destination or table claims
// nothing, a table the sink has started beats one it has not, and of two
// alike, the older destination's wins.
func TestTheConsoleRefusesWhatTheControllerWould(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers")
	f.sources.addApp("public.orders", "public.customers").Name = "shop"
	app := f.destinations.addWarehouse("public.orders")
	app.CreationTimestamp = metav1.NewTime(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))
	shop := f.destinations.addWarehouse("public.customers")
	shop.Name, shop.Spec.Source = "shop-wh", "shop"
	shop.CreationTimestamp = metav1.NewTime(time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC))
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	patch := func(name, tables string) (int, string) {
		return send(t, f.handler, http.MethodPatch, "/api/customer/destinations/"+name, admin, `{"tables":`+tables+`}`)
	}
	stored := func(name string) *v1alpha1.SnowflakeDestination {
		return &f.destinations.destinations["acme"][f.destinations.index("acme", name)]
	}
	both := `[{"schema":"public","name":"orders"},{"schema":"public","name":"customers"}]`
	// shop-wh has not started CUSTOMERS, and warehouse is older.
	if status, body := patch("warehouse", both); status != 200 {
		t.Errorf("the older destination taking a table not started = %d %s, want 200", status, body)
	}
	stored("warehouse").Spec.Tables = stored("warehouse").Spec.Tables[:1]
	// Started, it is shop-wh's.
	stored("shop-wh").Status.Tables = []v1alpha1.DestinationTableStatus{{Schema: "public", Name: "customers", WarehouseTable: "CUSTOMERS", State: v1alpha1.TableMerging}}
	if status, body := patch("warehouse", both); status != 409 ||
		!strings.Contains(body, "public.customers: the destination shop-wh already delivers into its warehouse table ACME_ANALYTICS.APP.CUSTOMERS") {
		t.Errorf("taking a table another destination has started = %d %s, want 409", status, body)
	}
	// Refused, it claims nothing.
	stored("shop-wh").Status.Tables[0].State = v1alpha1.TableRefused
	if status, body := patch("warehouse", both); status != 200 {
		t.Errorf("taking a table another destination was refused = %d %s, want 200", status, body)
	}
	// A destination of the source refused for giving way claims nothing,
	// and leaves the older one free to change.
	rival := f.destinations.addWarehouse("public.orders")
	rival.Name, rival.CreationTimestamp = "rival", metav1.NewTime(time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC))
	rival.Status.Conditions[0].Reason = v1alpha1.DestinationReasonRefused
	if status, body := patch("warehouse", `[{"schema":"public","name":"orders"}]`); status != 200 {
		t.Errorf("the older destination of the source changing = %d %s, want 200", status, body)
	}
	if status, body := patch("rival", `[{"schema":"public","name":"orders"}]`); status != 409 || !strings.Contains(body, "The destination warehouse already delivers the source app") {
		t.Errorf("the newer destination of the source changing = %d %s, want 409", status, body)
	}
	// The source gone, the tables cannot change.
	delete(f.sources.sources, "acme")
	if status, body := patch("warehouse", `[{"schema":"public","name":"orders"}]`); status != 409 || !strings.Contains(body, "The source app does not exist") {
		t.Errorf("changing the tables without the source = %d %s, want 409", status, body)
	}
}

func TestADestinationOfASourceBeingDeleted(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders", "public.customers").DeletionTimestamp = &metav1.Time{Time: time.Now()}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/destinations", admin, newDestination); status != 409 || !strings.Contains(body, "The source app is being deleted") {
		t.Errorf("= %d %s, want 409", status, body)
	}
}
