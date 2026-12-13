package provisioning

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// customSources are the custom sources of the golden files: shop writes two
// topics, one of which pos writes too, and old is being deleted.
var customSources = []CustomSource{
	{Name: "shop", Topics: []string{"orders", "payments"}},
	{Name: "pos", Topics: []string{"orders"}},
	{Name: "old", Topics: []string{"legacy"}, Deleting: true},
}

// With only custom sources, the template renders the registry, its gateway
// and the custom sources' users, and no Kafka Connect.
func TestRenderRegistryWithOnlyCustomSources(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	if spec.CDC() || !spec.Registry() {
		t.Fatalf("CDC() = %t, Registry() = %t; want the registry without CDC", spec.CDC(), spec.Registry())
	}
	var kinds []string
	for _, obj := range cdcObjects(renderSpec(t, spec)) {
		kinds = append(kinds, obj.GetKind()+" "+obj.GetName())
		if !slices.Contains(prunedKinds, obj.GroupVersionKind()) {
			t.Errorf("%s is rendered as an optional part, but the provisioner does not prune its kind", obj.GetKind())
		}
	}
	want := []string{
		"KafkaUser source-shop", "KafkaUser source-pos", "KafkaUser changeport-sources", "KafkaUser changeport-registry",
		"Deployment changeport-registry", "Service changeport-registry", "NetworkPolicy changeport-registry",
		"Deployment changeport-registry-gateway", "Service changeport-registry-gateway", "NetworkPolicy changeport-registry-gateway",
	}
	if !slices.Equal(kinds, want) {
		t.Errorf("optional objects = %v, want %v", kinds, want)
	}
}

func TestRenderCustomSourceUsers(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	objects := renderSpec(t, spec)
	shop := objectNamed(t, objects, "KafkaUser", "source-shop")
	if labels := shop.GetLabels(); labels[PartLabel] != PartCustomSource || labels["changeport.io/source"] != "shop" {
		t.Errorf("source-shop's labels = %v", labels)
	}
	if kind, _, _ := unstructured.NestedString(shop.Object, "spec", "authentication", "type"); kind != "scram-sha-512" {
		t.Errorf("source-shop authenticates with %q, want scram-sha-512", kind)
	}
	// The decoder reads the template's numbers as floats.
	if rate, _, _ := unstructured.NestedFloat64(shop.Object, "spec", "quotas", "producerByteRate"); rate != customSourceByteRate {
		t.Errorf("source-shop's quota = %v, want %d", rate, customSourceByteRate)
	}
	want := []string{
		"allow topic orders literal [Write Describe DescribeConfigs]",
		"allow topic payments literal [Write Describe DescribeConfigs]",
		"allow transactionalId shop. prefix [Write Describe]",
		"allow cluster  literal [IdempotentWrite Describe]",
	}
	if got := rights(t, shop); !slices.Equal(got, want) {
		t.Errorf("source-shop's rights = %v, want %v", got, want)
	}
	// A source being deleted has no user any more.
	if obj := find(objects, "KafkaUser", "source-old"); obj != nil {
		t.Errorf("the deleted source old still has its user")
	}

	// The customer's own user may not write any custom source's topic, each
	// once, until its source is gone; it still reads them.
	var denied []string
	for _, acl := range rights(t, objectNamed(t, objects, "KafkaUser", AdminUser)) {
		if strings.HasPrefix(acl, "deny topic") && strings.Contains(acl, "literal") {
			denied = append(denied, acl)
		}
	}
	wantDenied := []string{"deny topic legacy literal [Write]", "deny topic orders literal [Write]", "deny topic payments literal [Write]"}
	if !slices.Equal(denied, wantDenied) {
		t.Errorf("admin's denies of custom sources' topics = %v, want %v", denied, wantDenied)
	}

	// The custom source controller describes topics and their settings,
	// and touches nothing else.
	wantSources := []string{"allow topic * literal [Describe DescribeConfigs]", "allow cluster  literal [Describe]"}
	if got := rights(t, objectNamed(t, objects, "KafkaUser", SourcesUser)); !slices.Equal(got, wantSources) {
		t.Errorf("%s's rights = %v, want %v", SourcesUser, got, wantSources)
	}
}

// A topic under a Postgres source's prefix is that source's alone, so a
// custom source listing it gets no right to write it; the controller refuses
// it too.
func TestRenderCustomSourceUsersLeavePostgresTopics(t *testing.T) {
	spec := acme
	spec.Sources = []Source{{Name: "app"}}
	spec.CustomSources = []CustomSource{{Name: "shop", Topics: []string{"app.public.orders", "application", "orders"}}}
	want := []string{
		"allow topic application literal [Write Describe DescribeConfigs]",
		"allow topic orders literal [Write Describe DescribeConfigs]",
		"allow transactionalId shop. prefix [Write Describe]",
		"allow cluster  literal [IdempotentWrite Describe]",
	}
	if got := rights(t, objectNamed(t, renderSpec(t, spec), "KafkaUser", "source-shop")); !slices.Equal(got, want) {
		t.Errorf("source-shop's rights = %v, want %v", got, want)
	}
}

// rights are a KafkaUser's ACLs as "allow-or-deny resource name pattern [operations]".
func rights(t *testing.T, user *unstructured.Unstructured) []string {
	t.Helper()
	list, _, err := unstructured.NestedSlice(user.Object, "spec", "authorization", "acls")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, item := range list {
		acl := item.(map[string]any)
		resource := acl["resource"].(map[string]any)
		kind, _ := acl["type"].(string)
		if kind == "" {
			kind = "allow"
		}
		name, _ := resource["name"].(string)
		pattern, _ := resource["patternType"].(string)
		if pattern == "" {
			pattern = "literal"
		}
		var operations []string
		for _, operation := range acl["operations"].([]any) {
			operations = append(operations, operation.(string))
		}
		out = append(out, kind+" "+resource["type"].(string)+" "+name+" "+pattern+" ["+strings.Join(operations, " ")+"]")
	}
	return out
}

func find(objects []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	for _, obj := range objects {
		if obj.GetKind() == kind && obj.GetName() == name {
			return obj
		}
	}
	return nil
}

// A Postgres source and a custom source of one name render nothing alike,
// so a name the console let through twice never stops the customer.
func TestSpecValidatesCustomSources(t *testing.T) {
	for _, test := range []struct {
		name    string
		sources []CustomSource
		want    string
	}{
		{"a name that is no source's", []CustomSource{{Name: "Shop", Topics: []string{"orders"}}}, `source name "Shop"`},
		{"a name twice", []CustomSource{{Name: "shop", Topics: []string{"a"}}, {Name: "shop", Topics: []string{"b"}}}, `custom source "shop" is listed twice`},
		{"no topics", []CustomSource{{Name: "shop"}}, `custom source "shop" writes no topics`},
		{"a topic that is no topic", []CustomSource{{Name: "shop", Topics: []string{"a b"}}}, `custom source "shop": topic "a b"`},
		{"a reserved topic", []CustomSource{{Name: "shop", Topics: []string{"changeport.registry.x"}}}, `custom source "shop": topic "changeport.registry.x"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := acme
			spec.Sources = []Source{{Name: "app"}}
			spec.CustomSources = test.sources
			if err := spec.Validate(); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("Validate() = %v, want %q", err, test.want)
			}
		})
	}
}

func TestConsoleReadsCustomSourcesPasswords(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	secrets := spec.ConsoleSecrets()
	for _, want := range []string{"source-shop", "source-pos"} {
		if !slices.Contains(secrets, want) {
			t.Errorf("ConsoleSecrets() = %v, want it to have %s", secrets, want)
		}
	}
	if slices.Contains(secrets, "source-old") {
		t.Errorf("ConsoleSecrets() = %v, want no Secret of the deleted source old", secrets)
	}
}

// Brokers re-check a SASL connection's credentials every minute, so that a
// rotated or deleted user's programs stop within one.
func TestRenderBrokersReauthenticateEveryMinute(t *testing.T) {
	kafka := objectNamed(t, renderSpec(t, acme), "Kafka", "acme")
	if got, _, _ := unstructured.NestedFieldNoCopy(kafka.Object, "spec", "kafka", "config", "connections.max.reauth.ms"); got != float64(60000) {
		t.Errorf("connections.max.reauth.ms = %v, want 60000", got)
	}
	allowList, _, _ := unstructured.NestedStringSlice(kafka.Object, "spec", "kafka", "metricsConfig", "values", "allowList")
	if !slices.Contains(allowList, "kafka_server_produce_byte_rate") {
		t.Errorf("the brokers' metrics allowList has no per-user produce rate: %v", allowList)
	}
}

// The sink runs for destinations whenever the registry does, not only with
// Kafka Connect.
func TestSinkRunsWithTheRegistry(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	spec.Destinations = []Destination{{Name: "lake", Source: "shop"}}
	if !spec.Sink() {
		t.Error("Sink() = false with custom sources and a destination")
	}
}
