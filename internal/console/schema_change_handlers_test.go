package console

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
)

// topicSchemasOf is topic orders' or another's history with changes.
func topicSchemasOf(topic string, changes ...v1alpha1.SchemaChange) v1alpha1.TopicSchemas {
	return v1alpha1.TopicSchemas{
		ObjectMeta: metav1.ObjectMeta{Namespace: "customer-acme", Name: v1alpha1.TopicSchemasName(topic)},
		Spec:       v1alpha1.TopicSchemasSpec{Topic: topic},
		Status:     v1alpha1.TopicSchemasStatus{SchemaHistory: v1alpha1.SchemaHistory{SchemaChanges: changes}},
	}
}

// changedTopics are a source's topics with the versions of the changes each
// shows, as "orders 2 3".
func changedTopics(t *testing.T, source api.CustomSource) []string {
	t.Helper()
	var topics []string
	for _, topic := range source.Topics {
		if topic.SchemaChanges == nil {
			t.Fatalf("topic %s of source %s leaves out its changes", topic.Name, source.Name)
		}
		words := []string{topic.Name}
		for _, change := range *topic.SchemaChanges {
			words = append(words, fmt.Sprintf("%s%d", change.Part, change.Version))
		}
		topics = append(topics, strings.Join(words, " "))
	}
	return topics
}

// A topic that two sources write shows its changes on both, and an admin
// who acknowledges one on either has done so for both.
func TestAdminsAcknowledgeATopicsSchemaChangesOnce(t *testing.T) {
	f := newFixture(t)
	f.customSources.addShop("orders", "payments")
	returns := *f.customSources.sources["acme"][0].DeepCopy()
	returns.Name, returns.Spec.Topics = "returns-app", []string{"orders"}
	f.customSources.sources["acme"] = append(f.customSources.sources["acme"], returns)
	at := metav1.NewTime(time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC))
	f.customSources.schemas = []v1alpha1.TopicSchemas{topicSchemasOf("orders",
		v1alpha1.SchemaChange{At: at, Part: v1alpha1.SchemaPartValue, Version: 2, Severity: "Dangerous", Message: "Field price went from decimal(12,2) to decimal(12,4)."},
		v1alpha1.SchemaChange{At: at, Part: v1alpha1.SchemaPartValue, Version: 3, Severity: "Caution", Message: "Field note was dropped."},
	)}
	member := f.signer.token(t, session{user: "user_2", org: "org_acme", role: "member"})
	admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
	shown := func(name string) []string {
		t.Helper()
		status, body, _ := get(t, f.handler, "/api/customer/sources/"+name, member)
		if status != 200 {
			t.Fatalf("source %s = %d %s", name, status, body)
		}
		return changedTopics(t, customSource(t, body))
	}
	if got, want := shown("shop-app"), []string{"orders Value2 Value3", "payments"}; !slices.Equal(got, want) {
		t.Errorf("shop-app shows %q, want %q", got, want)
	}
	if got, want := shown("returns-app"), []string{"orders Value2 Value3"}; !slices.Equal(got, want) {
		t.Errorf("returns-app shows %q, want %q", got, want)
	}

	const acknowledge = `{"topic":"orders","changes":[{"part":"Value","version":2}]}`
	path := func(source string) string {
		return "/api/customer/sources/" + source + "/schema-changes/acknowledge"
	}
	if status, body := send(t, f.handler, http.MethodPost, path("shop-app"), member, acknowledge); status != 403 {
		t.Errorf("a member acknowledging = %d %s, want 403", status, body)
	}
	f.customSources.acknowledgeConflicts = 1
	status, body := send(t, f.handler, http.MethodPost, path("shop-app"), admin, acknowledge)
	if status != 200 {
		t.Fatalf("acknowledging = %d %s", status, body)
	}
	if got, want := changedTopics(t, customSource(t, body)), []string{"orders Value3", "payments"}; !slices.Equal(got, want) {
		t.Errorf("the answer shows %q, want %q", got, want)
	}
	if got, want := shown("returns-app"), []string{"orders Value3"}; !slices.Equal(got, want) {
		t.Errorf("returns-app shows %q once acknowledged on shop-app, want %q", got, want)
	}
	if !strings.Contains(f.log.String(), `"msg":"source schema changes acknowledged","audit":true,"tenant":"acme","user":"user_3","organization":"org_acme","source":"shop-app","kind":"custom","topic":"orders","changes":["Value 2"]`) {
		t.Errorf("no audit line in %s", f.log.String())
	}
	pending := func() []v1alpha1.SchemaChangeAcknowledgement {
		t.Helper()
		acknowledgements, err := v1alpha1.SchemaAcknowledgements(&f.customSources.schemas[0])
		if err != nil {
			t.Fatal(err)
		}
		return acknowledgements
	}
	if status, body := send(t, f.handler, http.MethodPost, path("returns-app"), admin, acknowledge); status != 200 || len(pending()) != 1 {
		t.Errorf("acknowledging again on the other source = %d %s, left %+v; want the one", status, body, pending())
	}

	// The list of sources shows them too.
	_, body, _ = get(t, f.handler, "/api/customer/sources", member)
	for _, source := range decode[api.SourceList](t, body).Sources {
		custom, err := source.AsCustomSource()
		if err != nil {
			t.Fatal(err)
		}
		if got := changedTopics(t, custom); got[0] != "orders Value3" {
			t.Errorf("the list shows %q of %s, want version 3 of orders", got, custom.Name)
		}
	}

	// A topic changed over and over ends in a conflict.
	f.customSources.acknowledgeConflicts = 3
	if status, body := send(t, f.handler, http.MethodPost, path("shop-app"), admin, `{"topic":"orders","changes":[{"part":"Value","version":3}]}`); status != 409 {
		t.Errorf("acknowledging through three conflicts = %d %s, want 409", status, body)
	}
	f.customSources.acknowledgeConflicts = 0
	for payload, want := range map[string]int{
		`{"topic":"refunds","changes":[{"part":"Value","version":2}]}`:                                404,
		`{"topic":"payments","changes":[{"part":"Value","version":2}]}`:                               200,
		`{"topic":"orders","changes":[]}`:                                                             400,
		`{"changes":[{"part":"Value","version":2}]}`:                                                  400,
		`{"schema":"public","changes":[{"part":"Value","version":2}]}`:                                400,
		`{"schema":"public","name":"orders","topic":"orders","changes":[{"part":"Key","version":2}]}`: 400,
		`{"schema":"public","name":"orders","changes":[{"part":"Value","version":2}]}`:                404,
	} {
		if status, body := send(t, f.handler, http.MethodPost, path("shop-app"), admin, payload); status != want {
			t.Errorf("acknowledging %s = %d %s, want %d", payload, status, body, want)
		}
	}
	if n := len(pending()); n != 1 {
		t.Errorf("%d acknowledgements left for the controller, want the one", n)
	}
	f.customSources.sources["acme"][0].DeletionTimestamp = &metav1.Time{Time: time.Now()}
	if status, body := send(t, f.handler, http.MethodPost, path("shop-app"), admin, `{"topic":"orders","changes":[{"part":"Value","version":3}]}`); status != 409 {
		t.Errorf("acknowledging on a deleted source = %d %s, want 409", status, body)
	}
}

// A request that saved its change says so, with the topics' other changes,
// even when their histories can't be read anymore.
func TestSavedChangesOfACustomSourceNeverAnswerWithAnError(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC))
	for name, tc := range map[string]struct {
		method, path, body string
		want               []string
	}{
		"acknowledging":       {http.MethodPost, "/schema-changes/acknowledge", `{"topic":"orders","changes":[{"part":"Value","version":2}]}`, []string{"orders Value3", "payments"}},
		"changing the topics": {http.MethodPatch, "", `{"topics":["orders"]}`, []string{"orders Value2 Value3"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.customSources.addShop("orders", "payments")
			f.customSources.failsOnceSaved = true
			f.customSources.schemas = []v1alpha1.TopicSchemas{topicSchemasOf("orders",
				v1alpha1.SchemaChange{At: at, Part: v1alpha1.SchemaPartValue, Version: 2, Severity: "Dangerous", Message: "m"},
				v1alpha1.SchemaChange{At: at, Part: v1alpha1.SchemaPartValue, Version: 3, Severity: "Caution", Message: "m"},
			)}
			admin := f.signer.token(t, session{user: "user_3", org: "org_acme", role: "admin"})
			status, body := send(t, f.handler, tc.method, "/api/customer/sources/shop-app"+tc.path, admin, tc.body)
			if status != 200 || !f.customSources.saved {
				t.Fatalf("answer = %d %s, saved %v; want 200 once saved", status, body, f.customSources.saved)
			}
			if got := changedTopics(t, customSource(t, body)); !slices.Equal(got, tc.want) {
				t.Errorf("the answer shows %q, want %q", got, tc.want)
			}
		})
	}
}
