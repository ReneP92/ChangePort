package provisioning

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ReneP92/changeport/internal/registrygateway"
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
		"Deployment changeport-registry-gateway", "PodDisruptionBudget changeport-registry-gateway", "Service changeport-registry-gateway",
		"NetworkPolicy changeport-registry-gateway",
	}
	if !slices.Equal(kinds, want) {
		t.Errorf("optional objects = %v, want %v", kinds, want)
	}
}

// The registry gateway lets each custom source's user in, with the password
// Strimzi writes to its Secret once it has made the user: until then the
// mount is empty, and the gateway starts without it. A source being
// deleted has no user.
func TestRenderRegistryGatewayKnowsCustomSources(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	deployment := objectNamed(t, renderSpec(t, spec), "Deployment", RegistryGateway)
	podSpec, _, _ := unstructured.NestedMap(deployment.Object, "spec", "template", "spec")
	containers, _, _ := unstructured.NestedSlice(podSpec, "containers")
	container := containers[0].(map[string]any)
	args, _, _ := unstructured.NestedStringSlice(container, "args")
	var custom []string
	for _, arg := range args {
		if value, ok := strings.CutPrefix(arg, "-custom-source="); ok {
			custom = append(custom, value)
		}
	}
	want := []string{
		"shop:source-shop:/etc/changeport/custom-sources/shop/password:orders,payments",
		"pos:source-pos:/etc/changeport/custom-sources/pos/password:orders",
	}
	if !slices.Equal(custom, want) {
		t.Errorf("custom sources = %v, want %v", custom, want)
	}
	volumes, _, _ := unstructured.NestedSlice(podSpec, "volumes")
	mounts, _, _ := unstructured.NestedSlice(container, "volumeMounts")
	for _, source := range []string{"shop", "pos"} {
		name := "custom-source-" + source
		volume := slices.IndexFunc(volumes, func(v any) bool { return v.(map[string]any)["name"] == name })
		if volume < 0 {
			t.Errorf("no volume %s", name)
			continue
		}
		secret, _, _ := unstructured.NestedMap(volumes[volume].(map[string]any), "secret")
		if secret["secretName"] != "source-"+source || secret["optional"] != true {
			t.Errorf("volume %s = %v, want source-%s's Secret, optional", name, secret, source)
		}
		if !slices.ContainsFunc(mounts, func(m any) bool {
			mount := m.(map[string]any)
			return mount["name"] == name && mount["mountPath"] == "/etc/changeport/custom-sources/"+source && mount["readOnly"] == true
		}) {
			t.Errorf("volume %s is not mounted at /etc/changeport/custom-sources/%s: %v", name, source, mounts)
		}
	}
	if strings.Contains(strings.Join(args, " "), "old") {
		t.Errorf("the gateway knows source old, which is being deleted: %v", args)
	}
}

// A new custom source rolls the gateway, as its pod mounts the source's
// Secret: registrations keep an answer through the roll from the other
// replica, while the stopping one still serves what the load balancer sends
// it.
func TestRenderRegistryGatewayRollsWithoutDroppingRegistrations(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	objects := renderSpec(t, spec)
	deployment := objectNamed(t, objects, "Deployment", RegistryGateway)
	replicas, _, _ := unstructured.NestedFloat64(deployment.Object, "spec", "replicas")
	unavailable, _, _ := unstructured.NestedFieldNoCopy(deployment.Object, "spec", "strategy", "rollingUpdate", "maxUnavailable")
	if replicas != 2 || unavailable != float64(0) {
		t.Errorf("replicas = %v, maxUnavailable = %v; want 2 rolled one new pod at a time", replicas, unavailable)
	}
	// Without it, the last pod on one node goes before the load balancer has
	// found the new pods' node, which leaves it no node at all.
	if ready, _, _ := unstructured.NestedFloat64(deployment.Object, "spec", "minReadySeconds"); ready < 10 {
		t.Errorf("an old pod goes %v seconds after a new one is ready, want 10 or more", ready)
	}
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if path, _, _ := unstructured.NestedString(containers[0].(map[string]any), "readinessProbe", "httpGet", "path"); path != "/readyz" {
		t.Errorf("readiness path = %q, want /readyz, which fails before the gateway stops", path)
	}
	// One slow answer, as from a busy node, does not take a pod out.
	if failures, _, _ := unstructured.NestedFloat64(containers[0].(map[string]any), "readinessProbe", "failureThreshold"); failures < 2 {
		t.Errorf("readiness fails after %v failed probes, want 2 or more", failures)
	}
	// Twice the shutdown delay, and as long for the last answers.
	if grace, _, _ := unstructured.NestedFloat64(deployment.Object, "spec", "template", "spec", "terminationGracePeriodSeconds"); grace <= 30 {
		t.Errorf("the gateway is killed %v seconds after it is asked to stop, want more than 30", grace)
	}
	// The replicas run on different nodes where they can, so that losing a
	// node leaves one.
	spread, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "topologySpreadConstraints")
	if len(spread) != 1 || spread[0].(map[string]any)["topologyKey"] != "kubernetes.io/hostname" || spread[0].(map[string]any)["whenUnsatisfiable"] != "ScheduleAnyway" {
		t.Errorf("the gateway's replicas spread by %v, want across nodes where they can", spread)
	}
	budget := objectNamed(t, objects, "PodDisruptionBudget", RegistryGateway)
	if unavailable, _, _ := unstructured.NestedFieldNoCopy(budget.Object, "spec", "maxUnavailable"); unavailable != float64(1) {
		t.Errorf("the gateway's disruption budget lets %v go at once, want 1", unavailable)
	}
	if labels := budget.GetLabels(); labels[PartLabel] != PartCDC && labels[PartLabel] != PartCustomSource {
		t.Errorf("the gateway's disruption budget is not pruned with it: %v", labels)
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

// The sink reads the topics custom sources' destinations deliver, each
// while its source writes it, and nothing else of the sources'.
func TestSinkReadsTheTopicsCustomDestinationsDeliver(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	spec.Destinations = []Destination{
		{Name: "lake", CustomSource: "shop", Topics: []string{"payments", "orders", "returns"}},
		{Name: "pos-lake", CustomSource: "pos", Topics: []string{"orders"}},
		{Name: "legacy", CustomSource: "old", Topics: []string{"legacy"}},
		{Name: "gone", CustomSource: "gone", Topics: []string{"gone"}},
	}
	objects := renderSpec(t, spec)
	got := acls(t, kafkaUser(t, objects, Sink))
	want := []string{
		"Describe topic literal orders", "Read topic literal orders",
		"Describe topic literal payments", "Read topic literal payments",
		"Describe group prefix changeport.sink.", "Read group prefix changeport.sink.",
	}
	if !slices.Equal(got, want) {
		t.Errorf("the sink's user may %v, want %v", got, want)
	}
	// Partitions added to a landed topic would move its keys, so the
	// customer's own user may not add them; the console refuses them too.
	var denied []string
	for _, acl := range rights(t, objectNamed(t, objects, "KafkaUser", AdminUser)) {
		if strings.HasPrefix(acl, "deny topic") && strings.Contains(acl, "literal") {
			denied = append(denied, acl)
		}
	}
	wantDenied := []string{"deny topic legacy literal [Write]", "deny topic orders literal [Write Alter]", "deny topic payments literal [Write Alter]"}
	if !slices.Equal(denied, wantDenied) {
		t.Errorf("admin's denies of custom sources' topics = %v, want %v", denied, wantDenied)
	}
	for _, bad := range []Destination{
		{Name: "both", Source: "app", CustomSource: "shop", Topics: []string{"orders"}},
		{Name: "neither"},
		{Name: "postgres-topics", Source: "app", Topics: []string{"orders"}},
		{Name: "reserved", CustomSource: "shop", Topics: []string{"__consumer_offsets"}},
	} {
		invalid := spec
		invalid.Destinations = []Destination{bad}
		if err := invalid.Validate(); err == nil {
			t.Errorf("Validate() of a destination %+v = nil, want an error", bad)
		}
	}
}

// The sink runs for destinations whenever the registry does, not only with
// Kafka Connect.
func TestSinkRunsWithTheRegistry(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	spec.Destinations = []Destination{{Name: "lake", CustomSource: "shop", Topics: []string{"orders"}}}
	if !spec.Sink() {
		t.Error("Sink() = false with custom sources and a destination")
	}
}

// Customers reach the gateway's public port alone: the port that says which
// custom sources it knows is the provisioner's, whose custom source
// controller asks.
func TestRenderRegistryGatewayAnswersTheProvisionerOnItsHealthPort(t *testing.T) {
	spec := acme
	spec.CustomSources = customSources
	policy := objectNamed(t, renderSpec(t, spec), "NetworkPolicy", RegistryGateway)
	ingress, _, _ := unstructured.NestedSlice(policy.Object, "spec", "ingress")
	want := []any{
		map[string]any{"ports": []any{map[string]any{"protocol": "TCP", "port": float64(8443)}}},
		map[string]any{
			"from": []any{map[string]any{
				"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": ConsoleNamespace}},
				"podSelector":       map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/name": "changeport-provisioner"}},
			}},
			"ports": []any{map[string]any{"protocol": "TCP", "port": float64(registrygateway.HealthPort)}},
		},
	}
	if !reflect.DeepEqual(ingress, want) {
		t.Errorf("the gateway's ingress = %v, want %v", ingress, want)
	}
}
