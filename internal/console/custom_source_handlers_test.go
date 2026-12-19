package console

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/schemaregistry"
	"github.com/ReneP92/changeport/internal/topics"
)

const newCustomSource = `{"kind":"custom","name":"shop-app","topics":["orders","payments"]}`

// detail is a problem's detail.
func detail(t *testing.T, body string) string {
	t.Helper()
	if d := decode[api.Problem](t, body).Detail; d != nil {
		return *d
	}
	return ""
}

// customSource decodes a source of the API as a custom one.
func customSource(t *testing.T, body string) api.CustomSource {
	t.Helper()
	source := decode[api.Source](t, body)
	if kind, err := source.Discriminator(); err != nil || kind != "custom" {
		t.Fatalf("source %s is not a custom one: %v", body, err)
	}
	custom, err := source.AsCustomSource()
	if err != nil {
		t.Fatal(err)
	}
	return custom
}

func TestAdminsCreateCustomSources(t *testing.T) {
	f := newFixture(t)
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 3, ReplicationFactor: 1}, {Name: "payments", Partitions: 1, ReplicationFactor: 1}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, newCustomSource)
	if status != 201 {
		t.Fatalf("creating a custom source = %d %s", status, body)
	}
	created := customSource(t, body)
	if created.Name != "shop-app" || created.User != "source-shop-app" || created.Phase != v1alpha1.CustomSourcePending || created.Ready ||
		created.CredentialsReady == nil || *created.CredentialsReady || len(created.Topics) != 2 || created.Topics[0].Name != "orders" || created.Topics[0].Joined {
		t.Errorf("created %+v", created)
	}
	stored := f.customSources.sources["acme"]
	if len(stored) != 1 || len(stored[0].Spec.ID) != 6 || !slices.Equal(stored[0].Spec.Topics, []string{"orders", "payments"}) {
		t.Errorf("stored %+v", stored)
	}
	if !strings.Contains(f.log.String(), `"msg":"source created","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom","topics":["orders","payments"]`) {
		t.Errorf("no audit line for the creation in %s", f.log.String())
	}
}

// Every refusal says why, on the form's field, before anything is created.
func TestCreatingACustomSourceSaysWhyNot(t *testing.T) {
	key := `{"type":"record","name":"Key","fields":[{"name":"id","type":"long"}]}`
	otherKey := `{"type":"record","name":"Key","fields":[{"name":"id","type":"string"}]}`
	many := make([]string, 51)
	for i := range many {
		many[i] = `"t` + strings.Repeat("x", i) + `"`
	}
	for _, c := range []struct {
		name, body, field, detail string
		status                    int
	}{
		{"a Postgres source's name", `{"kind":"custom","name":"app","topics":["orders"]}`, "name", "A source named app exists.", 400},
		{"a custom source's name", `{"kind":"custom","name":"pos","topics":["orders"]}`, "name", "A custom source named pos exists.", 400},
		{"a name of the platform's", `{"kind":"custom","name":"changeport-x","topics":["orders"]}`, "name", `Names starting with "changeport" are reserved for the platform.`, 400},
		{"a name that is no name", `{"kind":"custom","name":"Shop_App","topics":["orders"]}`, "name", "Use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit.", 400},
		{"the name of the console's page that adds a source", `{"kind":"custom","name":"new","topics":["orders"]}`, "name", "The console adds sources at /sources/new: choose another name.", 400},
		{"no topics", `{"kind":"custom","name":"shop-app","topics":[]}`, "topics", "Choose from 1 to 50 topics.", 400},
		{"too many topics", `{"kind":"custom","name":"shop-app","topics":[` + strings.Join(many, ",") + `]}`, "topics", "Choose from 1 to 50 topics.", 400},
		{"a topic twice", `{"kind":"custom","name":"shop-app","topics":["orders","orders"]}`, "topics", "Topic orders is chosen twice.", 400},
		{"a topic of the platform's", `{"kind":"custom","name":"shop-app","topics":["__consumer_offsets"]}`, "topics", `Topic __consumer_offsets: names starting with "_" are reserved for the platform.`, 400},
		{"a Postgres source's topic", `{"kind":"custom","name":"shop-app","topics":["app.public.orders"]}`, "topics", "Topic app.public.orders starts with app., the prefix of Postgres source app, and only that source writes it.", 400},
		{"a missing topic", `{"kind":"custom","name":"shop-app","topics":["missing"]}`, "topics", "Topic missing does not exist. Create it, and it joins the source.", 400},
		{"a compacted topic", `{"kind":"custom","name":"shop-app","topics":["state"]}`, "topics", "Topic state is compacted, and a source's topics keep every message.", 400},
		{"a key of two versions", `{"kind":"custom","name":"shop-app","topics":["keyed"]}`, "topics", "The key of topic keyed has 2 schema versions, and a source's topic keeps one.", 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			f.sources.addApp("public.orders")
			f.customSources.sources["acme"] = []v1alpha1.CustomSource{{ObjectMeta: metav1.ObjectMeta{Name: "pos"}, Spec: v1alpha1.CustomSourceSpec{Topics: []string{"orders"}}}}
			f.clusters.topics["acme"] = []topics.Topic{
				{Name: "orders", Partitions: 3, ReplicationFactor: 1},
				{Name: "keyed", Partitions: 1, ReplicationFactor: 1},
				{Name: "app.public.orders", Partitions: 1, ReplicationFactor: 1},
				{Name: "state", Partitions: 1, ReplicationFactor: 1, Configs: map[string]string{"cleanup.policy": "compact"}},
			}
			f.subjects.versions = map[string][]schemaregistry.RegisteredSchema{"keyed-key": {{Version: 1, Schema: key}, {Version: 2, Schema: otherKey}}}
			admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
			status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, c.body)
			problem := decode[api.Problem](t, body)
			if status != c.status || problem.Field == nil || *problem.Field != c.field || detail(t, body) != c.detail {
				t.Errorf("= %d %s, want %d on %s saying %q", status, body, c.status, c.field, c.detail)
			}
			if len(f.customSources.sources["acme"]) != 1 {
				t.Errorf("a refused source was created: %+v", f.customSources.sources["acme"])
			}
		})
	}
}

// Before a customer's first source brings up the schema registry, the
// topics' schemas are not checked: the controller checks them before the
// topics join. With a source, a registry that does not answer is no answer.
func TestCustomSourcesSchemasNeedTheRegistry(t *testing.T) {
	f := newFixture(t)
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 1, ReplicationFactor: 1}, {Name: "payments", Partitions: 1, ReplicationFactor: 1}}
	f.subjects.down = true
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, newCustomSource); status != 201 {
		t.Errorf("the first source = %d %s, want 201", status, body)
	}
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, `{"kind":"custom","name":"pos","topics":["orders"]}`)
	if problem := decode[api.Problem](t, body); status != 409 || problem.Title != "Changeport can't check the topics right now" {
		t.Errorf("a source while the registry is down = %d %s, want 409", status, body)
	}
}

func TestMembersSeeCustomSourcesButNotTheirCredentials(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	f.clusters.users["acme/source-shop-app"] = "Sh0p-p4ssword"
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	for _, path := range []string{"/api/customer/sources", "/api/customer/sources/shop-app"} {
		if status, body, _ := get(t, f.handler, path, member); status != 200 || !strings.Contains(body, `"kind":"custom"`) {
			t.Errorf("a member reading %s = %d %s, want 200", path, status, body)
		}
	}
	for _, r := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/customer/sources", newCustomSource},
		{http.MethodPatch, "/api/customer/sources/shop-app", `{"topics":["orders"]}`},
		{http.MethodDelete, "/api/customer/sources/shop-app?confirm=shop-app", ""},
		{http.MethodGet, "/api/customer/sources/shop-app/client-properties", ""},
		{http.MethodPost, "/api/customer/sources/shop-app/rotate-password", ""},
	} {
		if status, body := send(t, f.handler, r.method, r.path, member, r.body); status != 403 || strings.Contains(body, "Sh0p-p4ssword") {
			t.Errorf("a member: %s %s = %d %s, want 403", r.method, r.path, status, body)
		}
	}
	if len(f.customSources.deleted) != 0 || f.customSources.sources["acme"][0].Annotations != nil {
		t.Errorf("refused requests changed a source: %+v", f.customSources)
	}
}

func TestListingSourcesOfBothKinds(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders")
	f.customSources.addShop("orders")
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	_, body, _ := get(t, f.handler, "/api/customer/sources", member)
	var kinds []string
	for _, source := range decode[api.SourceList](t, body).Sources {
		kind, _ := source.Discriminator()
		value, _ := source.ValueByDiscriminator()
		switch s := value.(type) {
		case api.PostgresSource:
			kinds = append(kinds, kind+" "+s.Name)
		case api.CustomSource:
			kinds = append(kinds, kind+" "+s.Name)
		}
	}
	if !slices.Equal(kinds, []string{"postgres app", "custom shop-app"}) {
		t.Errorf("sources = %v, want both kinds by name", kinds)
	}
	_, body, _ = get(t, f.handler, "/api/customer/sources/shop-app", member)
	if shop := customSource(t, body); !shop.Ready || shop.CredentialsReady == nil || *shop.CredentialsReady || !shop.Topics[0].Joined || shop.Topics[0].HeldData {
		t.Errorf("shop-app = %+v, want it ready, its topic joined empty, and no password yet", shop)
	}
}

func TestAdminsChangeACustomSourcesTopics(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders")
	f.customSources.addShop("orders")
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 1, ReplicationFactor: 1}, {Name: "refunds", Partitions: 1, ReplicationFactor: 1}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPatch, "/api/customer/sources/shop-app", admin, `{"topics":["orders","refunds"]}`)
	if status != 200 || len(customSource(t, body).Topics) != 2 || !slices.Equal(f.customSources.sources["acme"][0].Spec.Topics, []string{"orders", "refunds"}) {
		t.Fatalf("adding a topic = %d %s", status, body)
	}
	if !strings.Contains(f.log.String(), `"msg":"source changed","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom","topics":["orders","refunds"]`) {
		t.Errorf("no audit line for the change in %s", f.log.String())
	}
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/sources/shop-app", admin, `{"topics":["refunds"]}`); status != 200 {
		t.Errorf("removing a topic = %d %s", status, body)
	}
	for _, c := range []struct{ name, path, body, detail string }{
		{"a missing topic", "/api/customer/sources/shop-app", `{"topics":["refunds","missing"]}`, "Topic missing does not exist. Create it, and it joins the source."},
		{"a Postgres source's settings", "/api/customer/sources/shop-app", `{"state":"Stopped"}`, "A custom source has topics, not tables, retention or a state."},
		{"topics of a Postgres source", "/api/customer/sources/app", `{"topics":["orders"]}`, "A Postgres source has tables, not topics."},
	} {
		if status, body := send(t, f.handler, http.MethodPatch, c.path, admin, c.body); status != 400 || detail(t, body) != c.detail {
			t.Errorf("%s = %d %s, want 400 saying %q", c.name, status, body, c.detail)
		}
	}
	f.customSources.changed = true
	if status, body := send(t, f.handler, http.MethodPatch, "/api/customer/sources/shop-app", admin, `{"topics":["orders"]}`); status != 409 {
		t.Errorf("a source changed meanwhile = %d %s, want 409", status, body)
	}
}

func TestDeletingACustomSourceTakesItsName(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/sources/shop-app?confirm=shop", admin, ""); status != 400 {
		t.Errorf("deleting with the wrong name = %d %s, want 400", status, body)
	}
	if status, body := send(t, f.handler, http.MethodDelete, "/api/customer/sources/shop-app?confirm=shop-app", admin, ""); status != 204 {
		t.Errorf("deleting = %d %s, want 204", status, body)
	}
	if !slices.Equal(f.customSources.deleted, []string{"acme/shop-app"}) ||
		!strings.Contains(f.log.String(), `"msg":"source deleted","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom"`) {
		t.Errorf("deleted %v, log %s", f.customSources.deleted, f.log.String())
	}
}

// A source's credentials are downloaded whole, once its user's password is
// made and while no new one is asked for: never one that is about to stop.
func TestDownloadingACustomSourcesClientProperties(t *testing.T) {
	f := newFixture(t)
	shop := f.customSources.addShop("orders")
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	path := "/api/customer/sources/shop-app/client-properties"
	notReady := "Its user's password is not made yet. Try again in a minute."
	if status, body := send(t, f.handler, http.MethodGet, path, admin, ""); status != 409 || detail(t, body) != notReady {
		t.Errorf("before the password is made = %d %s, want 409", status, body)
	}
	f.clusters.users["acme/source-shop-app"] = "Sh0p-p4ssword"
	// The page and the download agree with the controller, which may not
	// have seen the password yet.
	shop.Status.Conditions[0] = metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: metav1.ConditionFalse, ObservedGeneration: 1,
		Reason: v1alpha1.CustomSourceReasonWaitingForUser, Message: "Waiting for Kafka to make user source-shop-app's password.",
	}
	if status, body := send(t, f.handler, http.MethodGet, path, admin, ""); status != 409 || detail(t, body) != notReady {
		t.Errorf("before the controller sees the password = %d %s, want 409", status, body)
	}
	if _, body, _ := get(t, f.handler, "/api/customer/sources/shop-app", admin); customSource(t, body).CredentialsReady == nil || *customSource(t, body).CredentialsReady {
		t.Errorf("before the controller sees the password, the source = %s, want its credentials not ready", body)
	}
	shop.Status.Conditions[0] = metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: metav1.ConditionTrue, ObservedGeneration: 1,
		Reason: v1alpha1.CustomSourceReasonReady, Message: "Writes 1 topic as user source-shop-app.",
	}
	status, body, header := get(t, f.handler, path, admin)
	if status != 200 || !strings.Contains(body, `username="source-shop-app" password="Sh0p-p4ssword"`) || !strings.Contains(body, "bootstrap.servers=") ||
		!strings.HasPrefix(body, "# Kafka cluster of customer acme, as user source-shop-app\n") ||
		header.Get("Cache-Control") != "no-store" || header.Get("Content-Disposition") != `attachment; filename="acme-shop-app-client.properties"` {
		t.Errorf("downloading = %d %s %v", status, body, header)
	}
	if !strings.Contains(f.log.String(), `"msg":"credentials downloaded","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom"`) {
		t.Errorf("no audit line for the download in %s", f.log.String())
	}
	// A new password asked for, and not made yet.
	shop.Annotations = map[string]string{v1alpha1.RotatePasswordAnnotation: "2026-12-16T10:00:00Z"}
	if status, body := send(t, f.handler, http.MethodGet, path, admin, ""); status != 409 || !strings.Contains(body, "A new password is being made") {
		t.Errorf("while the password rotates = %d %s, want 409", status, body)
	}
	shop.Status.PasswordRotation = "2026-12-16T10:00:00Z"
	shop.Status.PasswordRotatedAt = &metav1.Time{Time: time.Date(2026, 12, 16, 10, 0, 1, 0, time.UTC)}
	if status, body := send(t, f.handler, http.MethodGet, path, admin, ""); status != 200 {
		t.Errorf("once the new password is made = %d %s, want 200", status, body)
	}
	if status, body := send(t, f.handler, http.MethodGet, "/api/customer/sources/app/client-properties", admin, ""); status != 404 {
		t.Errorf("a source that is not there = %d %s, want 404", status, body)
	}
}

func TestRotatingACustomSourcesPassword(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders")
	f.clusters.users["acme/source-shop-app"] = "Sh0p-p4ssword"
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	before := time.Now().UTC().Truncate(time.Second)
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources/shop-app/rotate-password", admin, "")
	if status != 200 || customSource(t, body).CredentialsReady == nil || *customSource(t, body).CredentialsReady {
		t.Fatalf("rotating = %d %s, want 200 with the credentials not ready", status, body)
	}
	asked, err := time.Parse(time.RFC3339, f.customSources.sources["acme"][0].Annotations[v1alpha1.RotatePasswordAnnotation])
	if err != nil || asked.Before(before) || asked.After(time.Now()) {
		t.Errorf("asked at %v, %v; want now", asked, err)
	}
	if !strings.Contains(f.log.String(), `"msg":"source password rotated","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom"`) {
		t.Errorf("no audit line for the rotation in %s", f.log.String())
	}
	f.customSources.sources["acme"][0].DeletionTimestamp = &metav1.Time{Time: time.Now()}
	if status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources/shop-app/rotate-password", admin, ""); status != 409 {
		t.Errorf("rotating a deleted source = %d %s, want 409", status, body)
	}
}

// A topic shows every source that writes it, and no source's topic is
// deleted.
func TestTopicsShowEverySourceThatWritesThem(t *testing.T) {
	f := newFixture(t)
	f.sources.addApp("public.orders")
	f.customSources.addShop("orders")
	f.customSources.sources["acme"] = append(f.customSources.sources["acme"], v1alpha1.CustomSource{ObjectMeta: metav1.ObjectMeta{Name: "pos"}, Spec: v1alpha1.CustomSourceSpec{Topics: []string{"orders"}}})
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 1, ReplicationFactor: 1}, {Name: "app.public.orders", Partitions: 1, ReplicationFactor: 1}}
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	_, body, _ := get(t, f.handler, "/api/customer/topics", admin)
	written := map[string][]string{}
	for _, topic := range decode[api.TopicList](t, body).Topics {
		for _, source := range topic.Sources {
			written[topic.Name] = append(written[topic.Name], string(source.Kind)+" "+source.Name)
		}
	}
	if !slices.Equal(written["orders"], []string{"custom pos", "custom shop-app"}) || !slices.Equal(written["app.public.orders"], []string{"postgres app"}) || len(written["acme-orders"]) != 0 {
		t.Errorf("topics' sources = %v", written)
	}
	status, body := send(t, f.handler, http.MethodDelete, "/api/customer/topics/orders", admin, "")
	if status != 409 || detail(t, body) != "Custom sources pos and shop-app write topic orders. Remove it from its sources first, and the topic is yours to delete." {
		t.Errorf("deleting a custom source's topic = %d %s, want 409", status, body)
	}
	if len(f.clusters.deleted) != 0 {
		t.Errorf("deleted %v", f.clusters.deleted)
	}
}

// Two admins may add sources of either kind under one name at once: the one
// that finds the other's made takes its own back.
func TestASourceNameTakenMeanwhileIsGivenBack(t *testing.T) {
	f := newFixture(t)
	f.clusters.topics["acme"] = []topics.Topic{{Name: "orders", Partitions: 1, ReplicationFactor: 1}}
	f.customSources.onCreate = func() { f.sources.addApp() }
	f.sources.sources["acme"] = nil
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	status, body := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, `{"kind":"custom","name":"app","topics":["orders"]}`)
	if status != 400 || detail(t, body) != "A source named app exists." {
		t.Errorf("creating a source whose name another took meanwhile = %d %s, want 400", status, body)
	}
	if !slices.Equal(f.customSources.deleted, []string{"acme/app"}) {
		t.Errorf("deleted %v, want the custom source taken back", f.customSources.deleted)
	}
}

func TestAPostgresSourceNameTakenMeanwhileIsGivenBack(t *testing.T) {
	f := newFixture(t)
	f.sources.onCreate = func() { f.customSources.addShop("orders") }
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	body := strings.Replace(newSource, `"name":"shop"`, `"name":"shop-app"`, 1)
	status, got := send(t, f.handler, http.MethodPost, "/api/customer/sources", admin, body)
	if status != 400 || detail(t, got) != "A custom source named shop-app exists." {
		t.Errorf("creating a Postgres source whose name a custom one took meanwhile = %d %s, want 400", status, got)
	}
	if !slices.Equal(f.sources.deleted, []string{"acme/shop-app"}) {
		t.Errorf("deleted %v, want the Postgres source taken back", f.sources.deleted)
	}
}
