package provisioning

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

func renderSpec(t *testing.T, spec Spec) []*unstructured.Unstructured {
	t.Helper()
	objects, err := Render(spec)
	if err != nil {
		t.Fatal(err)
	}
	return objects
}

func cdcObjects(objects []*unstructured.Unstructured) []*unstructured.Unstructured {
	_, cdc := splitCDC(objects)
	return cdc
}

func TestRenderCDCRuntimeOnlyWithSources(t *testing.T) {
	if cdc := cdcObjects(renderSpec(t, acme)); len(cdc) != 0 {
		t.Errorf("a customer without sources renders %d CDC objects", len(cdc))
	}
	// Without a published Connect image, the platform runs no sources.
	eks := Spec{CustomerID: "acme", Profile: ProductionProfile, Platform: EKSProdPlatform, Sources: sources}
	eks.Platform.ConnectImage = ""
	if cdc := cdcObjects(renderSpec(t, eks)); len(cdc) != 0 {
		t.Errorf("a platform without a Connect image renders %d CDC objects", len(cdc))
	}

	withSources := acme
	withSources.Sources = sources
	var kinds []string
	for _, obj := range cdcObjects(renderSpec(t, withSources)) {
		kinds = append(kinds, obj.GetKind()+" "+obj.GetName())
		if obj.GetNamespace() != withSources.Namespace() || obj.GetLabels()[TenantLabel] != "acme" {
			t.Errorf("%s %s is in namespace %q with tenant %q", obj.GetKind(), obj.GetName(), obj.GetNamespace(), obj.GetLabels()[TenantLabel])
		}
		// Reconcile deletes them once they are no longer rendered.
		if !slices.Contains(prunedKinds, obj.GroupVersionKind()) {
			t.Errorf("%s is rendered as part of CDC, but the provisioner does not prune its kind", obj.GetKind())
		}
	}
	want := []string{
		"KafkaUser changeport-connect", "KafkaUser changeport-transactions", "KafkaUser changeport-registry", "ConfigMap changeport-connect-metrics", "KafkaConnect changeport-connect",
		"KafkaTopic changeport.cdc.signals.app", "KafkaTopic changeport.cdc.notifications.app", "KafkaTopic changeport.cdc.heartbeat.app", "KafkaConnector app-x1y2z3",
		"KafkaTopic changeport.cdc.signals.billing", "KafkaTopic changeport.cdc.notifications.billing", "KafkaTopic changeport.cdc.heartbeat.billing",
		"Deployment changeport-registry", "Service changeport-registry",
		"NetworkPolicy changeport-connect-egress", "NetworkPolicy changeport-registry",
		"Deployment changeport-registry-gateway", "PodDisruptionBudget changeport-registry-gateway", "Service changeport-registry-gateway",
		"NetworkPolicy changeport-registry-gateway",
	}
	if !slices.Equal(kinds, want) {
		t.Errorf("CDC objects = %v, want %v", kinds, want)
	}
}

// The transactions controller's user finds the transactions open on the
// topics Kafka Connect writes, and ends those a broker restart left open:
// it may read no other topic, and write nothing but transaction markers.
func TestRenderTransactionsUser(t *testing.T) {
	spec := acme
	spec.Sources = sources
	user := objectNamed(t, renderSpec(t, spec), "KafkaUser", TransactionsUser)
	if kind, _, _ := unstructured.NestedString(user.Object, "spec", "authentication", "type"); kind != "tls" {
		t.Errorf("%s authenticates with %q, want tls", TransactionsUser, kind)
	}
	want := []string{
		"allow topic changeport.connect. prefix [Describe Read]",
		"allow topic changeport.cdc. prefix [Describe Read]",
		"allow topic app. prefix [Describe Read]",
		"allow topic billing. prefix [Describe Read]",
		"allow transactionalId connect-cluster-changeport.connect literal [Describe]",
		"allow transactionalId changeport.connect- prefix [Describe]",
		"allow cluster  literal [ClusterAction]",
	}
	if got := rights(t, user); !slices.Equal(got, want) {
		t.Errorf("%s's rights = %v, want %v", TransactionsUser, got, want)
	}
}

func TestSpecValidatesSources(t *testing.T) {
	for _, list := range [][]Source{{{Name: "App"}}, {{Name: "app"}, {Name: "app"}}, {{Name: ""}}, {{Name: "app.db"}}, {{Name: strings.Repeat("a", 41)}}} {
		spec := acme
		spec.Sources = list
		if spec.Validate() == nil {
			t.Errorf("Validate() accepted sources %v", list)
		}
	}
}

// acls returns a KafkaUser's ACLs as "operation resource-type pattern name".
func acls(t *testing.T, user *unstructured.Unstructured) []string {
	t.Helper()
	list, _, err := unstructured.NestedSlice(user.Object, "spec", "authorization", "acls")
	if err != nil {
		t.Fatal(err)
	}
	var result []string
	for _, a := range list {
		acl, _ := a.(map[string]any)
		resource, _, _ := unstructured.NestedString(acl, "resource", "type")
		name, _, _ := unstructured.NestedString(acl, "resource", "name")
		pattern, _, _ := unstructured.NestedString(acl, "resource", "patternType")
		operations, _, _ := unstructured.NestedStringSlice(acl, "operations")
		for _, operation := range operations {
			result = append(result, strings.TrimSpace(operation+" "+resource+" "+pattern+" "+name))
		}
	}
	return result
}

func kafkaUser(t *testing.T, objects []*unstructured.Unstructured, name string) *unstructured.Unstructured {
	t.Helper()
	for _, obj := range objects {
		if obj.GetKind() == "KafkaUser" && obj.GetName() == name {
			return obj
		}
	}
	t.Fatalf("no KafkaUser %s", name)
	return nil
}

// The Connect worker creates and writes only its own topics and the
// sources' topics, and reads only its own; the registry touches only its
// own. Neither can read a customer's topic.
func TestRenderCDCUsersCannotReadCustomerTopics(t *testing.T) {
	spec := acme
	spec.Sources = sources
	objects := renderSpec(t, spec)

	connect := acls(t, kafkaUser(t, objects, ConnectUser))
	want := []string{
		"Create topic prefix changeport.connect.", "Describe topic prefix changeport.connect.", "DescribeConfigs topic prefix changeport.connect.",
		"Read topic prefix changeport.connect.", "Write topic prefix changeport.connect.",
		"Describe group literal changeport.connect", "Read group literal changeport.connect",
		"Describe transactionalId literal connect-cluster-changeport.connect", "Write transactionalId literal connect-cluster-changeport.connect",
		"Describe transactionalId prefix changeport.connect-", "Write transactionalId prefix changeport.connect-",
		"Create topic prefix changeport.cdc.", "Describe topic prefix changeport.cdc.", "DescribeConfigs topic prefix changeport.cdc.",
		"Read topic prefix changeport.cdc.", "Write topic prefix changeport.cdc.",
		"Describe group prefix changeport.cdc.", "Read group prefix changeport.cdc.",
		"Create topic prefix app.", "Describe topic prefix app.", "DescribeConfigs topic prefix app.", "Write topic prefix app.",
		"Create topic prefix billing.", "Describe topic prefix billing.", "DescribeConfigs topic prefix billing.", "Write topic prefix billing.",
		"Describe cluster", "DescribeConfigs cluster",
	}
	if !slices.Equal(connect, want) {
		t.Errorf("Connect ACLs =\n%s\nwant\n%s", strings.Join(connect, "\n"), strings.Join(want, "\n"))
	}

	registry := acls(t, kafkaUser(t, objects, RegistryUser))
	for _, acl := range registry {
		if !strings.HasSuffix(acl, " cluster") && !strings.HasSuffix(acl, " prefix changeport.registry.") {
			t.Errorf("the registry may %s", acl)
		}
	}

	// Of all users but the customer's own, the console's tail, which shows
	// admins messages (TestRenderTailUserOnlyReads), the offsets user,
	// which Kafka lets commit offsets only as a reader
	// (TestRenderOffsetsUserOnlyCommits), and the agent, which looks at the
	// transaction markers at partitions' ends
	// (TestRenderPlatformUsersCannotTouchMessages), and the transactions
	// controller's, which Kafka lets describe the producers of only the
	// topics it may read, the topics Kafka Connect writes
	// (TestRenderTransactionsUser), only these read topics, all of them the
	// platform's.
	for _, obj := range objects {
		if obj.GetKind() != "KafkaUser" || obj.GetName() == AdminUser || obj.GetName() == TailUser || obj.GetName() == OffsetsUser || obj.GetName() == AgentUser ||
			obj.GetName() == TransactionsUser {
			continue
		}
		for _, acl := range acls(t, obj) {
			if (strings.HasPrefix(acl, "Read topic") || strings.HasPrefix(acl, "All ")) && !strings.HasPrefix(acl, "Read topic prefix changeport.") {
				t.Errorf("KafkaUser %s may %s", obj.GetName(), acl)
			}
		}
	}
}

func TestRenderCDCPlacementAndNetwork(t *testing.T) {
	eks := Spec{CustomerID: "acme", Profile: ProductionProfile, Platform: EKSProdPlatform, Sources: sources, Destinations: destinations, KubernetesAPI: eksAPIServer}
	eks.Platform.ConnectImage, eks.Platform.SinkImage = publishedConnectImage, "changeport/sink@sha256:"+strings.Repeat("0", 64)
	objects := renderSpec(t, eks)
	if limit, _, _ := unstructured.NestedString(objectOfKind(t, objects, "NodePool").Object, "spec", "limits", "cpu"); limit != "10" {
		t.Errorf("NodePool CPU limit = %q, want 10: three brokers, the CDC node and a replacement", limit)
	}
	for _, placed := range []struct {
		name string
		obj  *unstructured.Unstructured
		pod  []string
	}{
		{"KafkaConnect", objectOfKind(t, objects, "KafkaConnect"), []string{"spec", "template", "pod"}},
		{Registry, objectNamed(t, objects, "Deployment", Registry), []string{"spec", "template", "spec"}},
		{Sink, objectNamed(t, objects, "Deployment", Sink), []string{"spec", "template", "spec"}},
	} {
		spec, _, _ := unstructured.NestedMap(placed.obj.Object, placed.pod...)
		tolerations, _, _ := unstructured.NestedSlice(spec, "tolerations")
		if len(tolerations) != 1 {
			t.Errorf("%s tolerations = %v, want the tenant's taint", placed.name, tolerations)
		}
		if nodes, _, _ := unstructured.NestedMap(spec, "affinity", "nodeAffinity"); len(nodes) == 0 {
			t.Errorf("%s may run off the tenant's nodes", placed.name)
		}
		anti, _, _ := unstructured.NestedSlice(spec, "affinity", "podAntiAffinity", "requiredDuringSchedulingIgnoredDuringExecution")
		if len(anti) != 1 || !strings.Contains(strings.Join(mapStrings(anti[0]), " "), "dual-role") {
			t.Errorf("%s may run on a broker's node: %v", placed.name, anti)
		}
	}

	// The worker reaches the internet but not the cluster's networks or the
	// metadata service; on kind also the stand-in database.
	policy := func(objects []*unstructured.Unstructured) string {
		for _, obj := range objects {
			if obj.GetKind() == "NetworkPolicy" && obj.GetName() == ConnectCluster+"-egress" {
				egress, _, _ := unstructured.NestedSlice(obj.Object, "spec", "egress")
				return strings.Join(mapStrings(egress...), " ")
			}
		}
		t.Fatal("no egress NetworkPolicy for the Connect worker")
		return ""
	}
	onEKS := policy(objects)
	for _, want := range []string{"0.0.0.0/0", "10.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16", "100.64.0.0/10"} {
		if !strings.Contains(onEKS, want) {
			t.Errorf("the Connect worker's egress does not mention %s: %s", want, onEKS)
		}
	}
	if strings.Contains(onEKS, "source-postgres") {
		t.Error("on EKS the Connect worker may reach the source-postgres namespace")
	}
	onKind := acme
	onKind.Sources = sources
	if !strings.Contains(policy(renderSpec(t, onKind)), "source-postgres") {
		t.Error("on kind the Connect worker may not reach the stand-in database")
	}
}

// mapStrings flattens values into their strings, for searching.
func mapStrings(values ...any) []string {
	var result []string
	for _, value := range values {
		switch v := value.(type) {
		case map[string]any:
			for key, inner := range v {
				result = append(result, key)
				result = append(result, mapStrings(inner)...)
			}
		case []any:
			result = append(result, mapStrings(v...)...)
		case string:
			result = append(result, v)
		}
	}
	return result
}

// The provisioner's ClusterRole lets it delete what it prunes.
func TestProvisionerMayPruneTheCDCRuntime(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "deploy", "base", "provisioner", "provisioner.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	allowed := map[string][]string{}
	decoder := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(string(data)), 4096)
	for {
		var obj unstructured.Unstructured
		if err := decoder.Decode(&obj.Object); err != nil {
			break
		}
		if obj.GetKind() != "ClusterRole" || obj.GetName() != "changeport-provisioner" {
			continue
		}
		rules, _, _ := unstructured.NestedSlice(obj.Object, "rules")
		for _, r := range rules {
			rule, _ := r.(map[string]any)
			groups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
			resources, _, _ := unstructured.NestedStringSlice(rule, "resources")
			verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
			for _, group := range groups {
				for _, resource := range resources {
					allowed[group+"/"+resource] = append(allowed[group+"/"+resource], verbs...)
				}
			}
		}
	}
	resources := map[string]string{"KafkaUser": "kafkausers", "KafkaConnect": "kafkaconnects", "KafkaConnector": "kafkaconnectors", "KafkaTopic": "kafkatopics", "Deployment": "deployments", "PodDisruptionBudget": "poddisruptionbudgets", "Service": "services", "NetworkPolicy": "networkpolicies", "ConfigMap": "configmaps", "ServiceAccount": "serviceaccounts", "Role": "roles", "RoleBinding": "rolebindings"}
	for _, kind := range prunedKinds {
		resource, ok := resources[kind.Kind]
		if !ok {
			t.Fatalf("no resource name for %s", kind.Kind)
		}
		verbs := allowed[kind.Group+"/"+resource]
		for _, verb := range []string{"get", "create", "patch", "list", "delete"} {
			if !slices.Contains(verbs, verb) {
				t.Errorf("the provisioner may not %s %s, which it prunes", verb, resource)
			}
		}
	}
}

// addKubernetesAPI gives the fake cluster the EndpointSlice of the API
// server's Service, as every cluster has.
func addKubernetesAPI(cluster *fakeCluster, addresses ...string) {
	slice := &unstructured.Unstructured{Object: map[string]any{
		"ports":     []any{map[string]any{"name": "https", "port": int64(6443), "protocol": "TCP"}},
		"endpoints": []any{map[string]any{"addresses": toAny(addresses)}},
	}}
	slice.SetGroupVersionKind(sliceGVK)
	slice.SetNamespace("default")
	slice.SetName("kubernetes")
	slice.SetLabels(map[string]string{"kubernetes.io/service-name": "kubernetes"})
	cluster.objects[fakeKey(sliceGVK, "default", "kubernetes")] = slice
}

func toAny(values []string) []any {
	result := make([]any, len(values))
	for i, v := range values {
		result[i] = v
	}
	return result
}

// The Connect worker may reach the API server's addresses, which the
// provisioner looks up.
func TestReconcileLetsConnectReachTheKubernetesAPI(t *testing.T) {
	cluster := newFakeCluster()
	p := testProvisioner(cluster)
	spec := acme
	spec.Sources = sources
	if _, err := p.Reconcile(t.Context(), spec); err == nil || !strings.Contains(err.Error(), "has no addresses") {
		t.Errorf("Reconcile() without the API server's addresses = %v", err)
	}
	addKubernetesAPI(cluster, "172.19.0.6", "172.19.0.5")
	provision(t, p, spec)
	policy := cluster.objects[fakeKey(policyGVK, spec.Namespace(), ConnectCluster+"-egress")]
	egress := strings.Join(mapStrings(policy.Object["spec"]), " ")
	if !strings.Contains(egress, "172.19.0.5/32") || !strings.Contains(egress, "172.19.0.6/32") {
		t.Errorf("the Connect worker's egress does not allow the API server: %s", egress)
	}
	// Without sources, it is not looked up.
	if _, err := testProvisioner(newFakeCluster()).Reconcile(t.Context(), acme); err != nil {
		t.Errorf("Reconcile() without sources = %v", err)
	}
}

func TestReconcileReportsTheCDCRuntimeApart(t *testing.T) {
	cluster := newFakeCluster()
	addKubernetesAPI(cluster, "172.19.0.5")
	p := testProvisioner(cluster)
	spec := acme
	spec.Sources = sources
	provision(t, p, spec)
	cluster.setStatus(kafkaGVK, spec.Namespace(), spec.ClusterName(), readyTrue)
	cluster.setUsersReady(spec)

	// The customer's cluster is Ready while the CDC runtime is not.
	progress, err := p.Reconcile(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if !progress.Ready() || progress.Users.String() != "Ready" {
		t.Errorf("progress = %+v, want the cluster ready without the CDC runtime's users", progress)
	}
	if progress.CDC.Ready || progress.CDC.Object != "KafkaUser customer-acme/changeport-connect" {
		t.Errorf("CDC = %+v, want it waiting for the Connect user", progress.CDC)
	}

	for _, user := range []string{ConnectUser, TransactionsUser, RegistryUser} {
		cluster.setStatus(kafkaUserGVK, spec.Namespace(), user, readyTrue)
	}
	if progress, _ = p.Reconcile(t.Context(), spec); progress.CDC.Object != "KafkaConnect customer-acme/changeport-connect" {
		t.Errorf("CDC = %+v, want it waiting for Connect", progress.CDC)
	}
	cluster.setStatus(connectGVK, spec.Namespace(), ConnectCluster, readyTrue)
	if progress, _ = p.Reconcile(t.Context(), spec); progress.CDC.Object != "Deployment customer-acme/changeport-registry" {
		t.Errorf("CDC = %+v, want it waiting for the registry", progress.CDC)
	}
	for _, name := range []string{Registry, RegistryGateway} {
		deployment := cluster.objects[fakeKey(deploymentGVK, spec.Namespace(), name)]
		deployment.Object["status"] = map[string]any{"observedGeneration": int64(0), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
	}
	if progress, _ = p.Reconcile(t.Context(), spec); !progress.CDC.Ready || progress.CDC.Status != "Kafka Connect and the schema registry run for 2 sources" {
		t.Errorf("CDC = %+v, want it ready", progress.CDC)
	}

	// A destination waits for the sink, user first.
	spec.Destinations = []Destination{{Name: "warehouse", Source: "app"}}
	if progress, _ = p.Reconcile(t.Context(), spec); progress.CDC.Ready || progress.CDC.Object != "KafkaUser customer-acme/changeport-sink" {
		t.Errorf("CDC = %+v, want it waiting for the sink's user", progress.CDC)
	}
	cluster.setStatus(kafkaUserGVK, spec.Namespace(), Sink, readyTrue)
	if progress, _ = p.Reconcile(t.Context(), spec); progress.CDC.Ready || progress.CDC.Object != "Deployment customer-acme/changeport-sink" {
		t.Errorf("CDC = %+v, want it waiting for the sink", progress.CDC)
	}
	cluster.objects[fakeKey(deploymentGVK, spec.Namespace(), Sink)].Object["status"] = map[string]any{"observedGeneration": int64(0), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
	if progress, _ = p.Reconcile(t.Context(), spec); !progress.CDC.Ready || progress.CDC.Status != "Kafka Connect, the schema registry and the Snowflake sink run for 2 sources and 1 destination" {
		t.Errorf("CDC = %+v, want it ready", progress.CDC)
	}

	// A platform without the sink's image says so, rather than seem ready.
	spec.Platform.SinkImage = ""
	if progress, _ = p.Reconcile(t.Context(), spec); progress.CDC.Ready || !strings.Contains(progress.CDC.Status, "has no sink image") {
		t.Errorf("CDC = %+v, want it to say the platform has no sink image", progress.CDC)
	}
}

// With custom sources alone, the runtime is the registry and its gateway:
// no Kafka Connect to wait for. The sources' own users are theirs to wait
// for, which their status says.
func TestReconcileReportsTheRegistryOfCustomSources(t *testing.T) {
	cluster := newFakeCluster()
	addKubernetesAPI(cluster, "172.19.0.5")
	p := testProvisioner(cluster)
	spec := acme
	spec.CustomSources = customSources
	provision(t, p, spec)
	cluster.setStatus(kafkaGVK, spec.Namespace(), spec.ClusterName(), readyTrue)
	cluster.setUsersReady(spec)
	cluster.setStatus(kafkaUserGVK, spec.Namespace(), RegistryUser, readyTrue)
	if progress, _ := p.Reconcile(t.Context(), spec); progress.CDC.Object != "Deployment customer-acme/changeport-registry" {
		t.Errorf("CDC = %+v, want it waiting for the registry", progress.CDC)
	}
	for _, name := range []string{Registry, RegistryGateway} {
		deployment := cluster.objects[fakeKey(deploymentGVK, spec.Namespace(), name)]
		deployment.Object["status"] = map[string]any{"observedGeneration": int64(0), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
	}
	if progress, _ := p.Reconcile(t.Context(), spec); !progress.CDC.Ready || progress.CDC.Status != "The schema registry runs for 2 custom sources" {
		t.Errorf("CDC = %+v, want it ready", progress.CDC)
	}
	spec.Sources = sources
	spec.Destinations = []Destination{{Name: "warehouse", Source: "app"}}
	provision(t, p, spec)
	for _, user := range []string{ConnectUser, TransactionsUser, Sink} {
		cluster.setStatus(kafkaUserGVK, spec.Namespace(), user, readyTrue)
	}
	cluster.setStatus(connectGVK, spec.Namespace(), ConnectCluster, readyTrue)
	cluster.objects[fakeKey(deploymentGVK, spec.Namespace(), Sink)].Object["status"] = map[string]any{"observedGeneration": int64(0), "updatedReplicas": int64(1), "availableReplicas": int64(1)}
	want := "Kafka Connect, the schema registry and the Snowflake sink run for 2 sources, 2 custom sources and 1 destination"
	if progress, _ := p.Reconcile(t.Context(), spec); !progress.CDC.Ready || progress.CDC.Status != want {
		t.Errorf("CDC = %+v, want %q", progress.CDC, want)
	}
}

func TestReconcileWithSourcesOnAPlatformWithoutConnect(t *testing.T) {
	spec := Spec{CustomerID: "acme", Profile: DevProfile, Platform: KindPlatform, Sources: sources}
	spec.Platform.ConnectImage = ""
	progress, err := testProvisioner(newFakeCluster()).Reconcile(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if progress.CDC.Ready || !strings.Contains(progress.CDC.Status, "do not run on platform kind yet") {
		t.Errorf("CDC = %+v", progress.CDC)
	}
}

// Once the last source is gone, the CDC runtime goes; the customer's other
// objects, and objects of other customers, stay.
func TestReconcilePrunesTheCDCRuntime(t *testing.T) {
	cluster := newFakeCluster()
	addKubernetesAPI(cluster, "172.19.0.5")
	p := testProvisioner(cluster)
	spec := acme
	spec.Sources = sources
	provision(t, p, spec)
	other := Spec{CustomerID: "globex", Profile: DevProfile, Platform: KindPlatform, Sources: sources}
	provision(t, p, other)

	// Strimzi copies the KafkaConnect's labels onto the Services and the
	// NetworkPolicy it makes for it, naming itself their manager and the
	// KafkaConnect their owner; those are its own to delete.
	for _, kind := range []string{"Service", "NetworkPolicy"} {
		made := &unstructured.Unstructured{}
		made.SetGroupVersionKind(serviceGVK)
		if kind == "NetworkPolicy" {
			made.SetGroupVersionKind(policyGVK)
		}
		made.SetNamespace(spec.Namespace())
		made.SetName("changeport-connect-connect")
		made.SetLabels(map[string]string{PartLabel: PartCDC, TenantLabel: "acme", "app.kubernetes.io/managed-by": "strimzi-cluster-operator"})
		made.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "kafka.strimzi.io/v1", Kind: "KafkaConnect", Name: ConnectCluster, UID: "1"}})
		cluster.objects[fakeKey(made.GroupVersionKind(), made.GetNamespace(), made.GetName())] = made
	}
	// An object of the provisioner's own that a person gave an owner is left
	// alone too.
	owned := cluster.objects[fakeKey(serviceGVK, spec.Namespace(), Registry)].DeepCopy()
	owned.SetName("changeport-registry-owned")
	owned.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: "2"}})
	cluster.objects[fakeKey(serviceGVK, spec.Namespace(), owned.GetName())] = owned

	// Removing one source keeps the runtime, without that source's ACL and
	// topics.
	spec.Sources = sources[:1]
	provision(t, p, spec)
	slices.Sort(cluster.deleted)
	if want := []string{"KafkaTopic:customer-acme/changeport.cdc.heartbeat.billing", "KafkaTopic:customer-acme/changeport.cdc.notifications.billing", "KafkaTopic:customer-acme/changeport.cdc.signals.billing"}; !slices.Equal(cluster.deleted, want) {
		t.Errorf("removing one of two sources deleted %v, want %v", cluster.deleted, want)
	}
	cluster.deleted = nil
	connect := acls(t, cluster.objects[fakeKey(kafkaUserGVK, spec.Namespace(), ConnectUser)])
	if slices.Contains(connect, "Write topic prefix billing.") {
		t.Error("the Connect user may still write the removed source's topics")
	}

	spec.Sources = nil
	provision(t, p, spec)
	slices.Sort(cluster.deleted)
	want := []string{
		"ConfigMap:customer-acme/changeport-connect-metrics",
		"Deployment:customer-acme/changeport-registry", "Deployment:customer-acme/changeport-registry-gateway", "KafkaConnect:customer-acme/changeport-connect", "KafkaConnector:customer-acme/app-x1y2z3",
		"KafkaTopic:customer-acme/changeport.cdc.heartbeat.app", "KafkaTopic:customer-acme/changeport.cdc.notifications.app", "KafkaTopic:customer-acme/changeport.cdc.signals.app",
		"KafkaUser:customer-acme/changeport-connect", "KafkaUser:customer-acme/changeport-registry", "KafkaUser:customer-acme/changeport-transactions",
		"NetworkPolicy:customer-acme/changeport-connect-egress", "NetworkPolicy:customer-acme/changeport-registry",
		"NetworkPolicy:customer-acme/changeport-registry-gateway", "PodDisruptionBudget:customer-acme/changeport-registry-gateway",
		"Service:customer-acme/changeport-registry", "Service:customer-acme/changeport-registry-gateway",
	}
	if !slices.Equal(cluster.deleted, want) {
		t.Errorf("deleted %v, want %v", cluster.deleted, want)
	}
	for _, key := range []string{
		fakeKey(kafkaUserGVK, spec.Namespace(), AdminUser), fakeKey(deploymentGVK, spec.Namespace(), "changeport-agent"),
		fakeKey(connectGVK, other.Namespace(), ConnectCluster), fakeKey(serviceGVK, spec.Namespace(), "changeport-connect-connect"),
		fakeKey(policyGVK, spec.Namespace(), "changeport-connect-connect"), fakeKey(serviceGVK, spec.Namespace(), "changeport-registry-owned"),
	} {
		if cluster.objects[key] == nil {
			t.Errorf("%s was deleted", key)
		}
	}

	// Nothing is left to prune.
	cluster.deleted = nil
	provision(t, p, spec)
	if len(cluster.deleted) != 0 {
		t.Errorf("a second reconcile deleted %v", cluster.deleted)
	}
}

// A source's connector renders once its credentials reach the worker, with
// the source's settings, and stops with the source.
func TestRenderConnector(t *testing.T) {
	spec := acme
	spec.Sources = []Source{{Name: "app", Connector: appConnector()}}
	connector := objectOfKind(t, renderSpec(t, spec), "KafkaConnector")
	config, _, _ := unstructured.NestedStringMap(stringify(connector.Object), "spec", "config")
	for key, want := range map[string]string{
		"database.hostname": "app.abc123.us-east-1.rds.amazonaws.com", "database.port": "5432", "database.user": "changeport_app_x1y2z3",
		"database.password": "${directory:/mnt/sources:app}", "database.sslmode": "verify-full", "database.sslrootcert": "/mnt/sources/app.ca",
		"slot.name": "changeport_app_x1y2z3", "publication.name": "changeport_app_x1y2z3", "publication.autocreate.mode": "disabled",
		"table.include.list": `public\.orders,Sales\.Order\ Lines`, "topic.prefix": "app", "tombstones.on.delete": "true",
		"topic.creation.default.retention.ms": "3600000", "topic.creation.default.local.retention.ms": "3600000",
		"heartbeat.interval.ms": "10000", "message.prefix.exclude.list": "changeport-heartbeat",
		"exactly.once.support": "required", "transaction.boundary": "poll",
	} {
		if config[key] != want {
			t.Errorf("%s = %q, want %q", key, config[key], want)
		}
	}
	if state, _, _ := unstructured.NestedString(connector.Object, "spec", "state"); state != "running" {
		t.Errorf("state = %q", state)
	}
	// The worker writes each task's records and offsets in one transaction.
	worker, _, _ := unstructured.NestedStringMap(stringify(objectOfKind(t, renderSpec(t, spec), "KafkaConnect").Object), "spec", "config")
	if worker["exactly.once.source.support"] != "enabled" {
		t.Errorf("exactly.once.source.support = %q, want enabled", worker["exactly.once.source.support"])
	}
	// The one worker gets back the tasks it lost at once: there is no
	// other to wait for.
	if replicas, _, _ := unstructured.NestedFieldNoCopy(objectOfKind(t, renderSpec(t, spec), "KafkaConnect").Object, "spec", "replicas"); replicas != float64(1) ||
		worker["scheduled.rebalance.max.delay.ms"] != "0" {
		t.Errorf("replicas = %v, scheduled.rebalance.max.delay.ms = %q; want 1 worker that waits for no other", replicas, worker["scheduled.rebalance.max.delay.ms"])
	}

	// A week's retention keeps the brokers' local day, and a source without
	// a CA trusts the public authorities; a stopped source stops.
	spec.Sources[0].Connector.RetentionMs, spec.Sources[0].Connector.CA, spec.Sources[0].Connector.Running = 604800000, false, false
	connector = objectOfKind(t, renderSpec(t, spec), "KafkaConnector")
	config, _, _ = unstructured.NestedStringMap(stringify(connector.Object), "spec", "config")
	if _, ok := config["topic.creation.default.local.retention.ms"]; ok || config["database.sslfactory"] != "org.postgresql.ssl.DefaultJavaSSLFactory" || config["database.sslrootcert"] != "" {
		t.Errorf("config = %v, want no local retention and the JVM's authorities", config)
	}
	if state, _, _ := unstructured.NestedString(connector.Object, "spec", "state"); state != "stopped" {
		t.Errorf("state = %q, want stopped", state)
	}

	// Before its credentials reach the worker, a source has no connector.
	spec.Sources[0].Connector = nil
	for _, obj := range renderSpec(t, spec) {
		if obj.GetKind() == "KafkaConnector" {
			t.Error("a source without credentials has a connector")
		}
	}
}

func TestSpecValidatesConnectors(t *testing.T) {
	for name, change := range map[string]func(*Connector){
		"another source's name": func(c *Connector) { c.Name = "billing-x1y2z3" },
		"a host with a slash":   func(c *Connector) { c.Host = "db/x" },
		"a port of 0":           func(c *Connector) { c.Port = 0 },
		"no tables":             func(c *Connector) { c.TableIncludeList = "" },
		"an unknown TLS mode":   func(c *Connector) { c.TLSMode = "require" },
		"verify-ca without CA":  func(c *Connector) { c.TLSMode, c.CA = "verify-ca", false },
	} {
		connector := appConnector()
		change(connector)
		spec := acme
		spec.Sources = []Source{{Name: "app", Connector: connector}}
		if spec.Validate() == nil {
			t.Errorf("Validate() accepted a connector with %s", name)
		}
	}
}

// stringify turns a rendered object's numbers and booleans into strings, as
// Kafka Connect reads connector configurations.
func stringify(value any) map[string]any {
	object, _ := stringifyValue(value).(map[string]any)
	return object
}

func stringifyValue(value any) any {
	switch v := value.(type) {
	case map[string]any:
		result := map[string]any{}
		for key, inner := range v {
			result[key] = stringifyValue(inner)
		}
		return result
	case []any:
		result := make([]any, len(v))
		for i, inner := range v {
			result[i] = stringifyValue(inner)
		}
		return result
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func objectNamed(t *testing.T, objects []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	t.Helper()
	for _, obj := range objects {
		if obj.GetKind() == kind && obj.GetName() == name {
			return obj
		}
	}
	t.Fatalf("no %s %s", kind, name)
	return nil
}

// The registry gateway serves the registry at the customer's registry name
// on its own load balancer, which keeps clients' addresses, with the
// customer's Kafka user's password and the listener's certificate.
func TestRenderRegistryGateway(t *testing.T) {
	eks := Spec{CustomerID: "acme", Profile: ProductionProfile, Platform: EKSProdPlatform, Sources: sources, KubernetesAPI: eksAPIServer}
	eks.Platform.ConnectImage, eks.Platform.RegistryGatewayImage = publishedConnectImage, publishedGatewayImage
	objects := renderSpec(t, eks)
	service := objectNamed(t, objects, "Service", RegistryGateway)
	annotations := service.GetAnnotations()
	// A client's connections may go to either replica: on kind, session
	// affinity held new connections to a stopping replica through a roll,
	// and 2 of 51 requests got no answer.
	if affinity, _, _ := unstructured.NestedString(service.Object, "spec", "sessionAffinity"); affinity == "ClientIP" {
		t.Error("gateway Service keeps a client's connections on one replica")
	}
	if annotations[externalDNSHostname] != "registry.acme.kafka.changeport.app" ||
		annotations["service.beta.kubernetes.io/aws-load-balancer-target-group-attributes"] != "preserve_client_ip.enabled=true" ||
		annotations["service.beta.kubernetes.io/aws-load-balancer-scheme"] != "internet-facing" {
		t.Errorf("gateway Service annotations = %v", annotations)
	}
	if class, _, _ := unstructured.NestedString(service.Object, "spec", "loadBalancerClass"); class != "eks.amazonaws.com/nlb" {
		t.Errorf("gateway Service class = %q", class)
	}
	deployment := objectNamed(t, objects, "Deployment", RegistryGateway)
	containers, _, _ := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	args, _, _ := unstructured.NestedStringSlice(containers[0].(map[string]any), "args")
	if strings.Join(args, " ") != "-upstream=http://changeport-registry:8080/apis/ccompat/v7 -username=admin -sources=app,billing" {
		t.Errorf("gateway args = %v", args)
	}
	volumes := strings.Join(mapStrings(deployment.Object["spec"]), " ")
	if !strings.Contains(volumes, "external-listener-tls") || !strings.Contains(volumes, "admin") {
		t.Errorf("the gateway does not mount the listener's certificate and the admin user's password: %s", volumes)
	}

	// Without a published image, there is no gateway.
	eks.Platform.RegistryGatewayImage = ""
	for _, obj := range renderSpec(t, eks) {
		if obj.GetName() == RegistryGateway {
			t.Errorf("a platform without the gateway's image renders %s %s", obj.GetKind(), obj.GetName())
		}
	}
}

// The customer's user may use everything but the platform's: the Connect
// worker's transactional IDs, which would fence its leader or a source's
// task, the platform's topics and groups, and Kafka's own topics and the
// topics of a source while it keeps them, which the customer may read only.
func TestRenderCustomerCannotTouchThePlatforms(t *testing.T) {
	denied := func(spec Spec) []string {
		t.Helper()
		list, _, err := unstructured.NestedSlice(kafkaUser(t, renderSpec(t, spec), AdminUser).Object, "spec", "authorization", "acls")
		if err != nil {
			t.Fatal(err)
		}
		var result []string
		for _, a := range list {
			acl, _ := a.(map[string]any)
			if acl["type"] != "deny" {
				continue
			}
			resource, _, _ := unstructured.NestedString(acl, "resource", "type")
			name, _, _ := unstructured.NestedString(acl, "resource", "name")
			pattern, _, _ := unstructured.NestedString(acl, "resource", "patternType")
			operations, _, _ := unstructured.NestedStringSlice(acl, "operations")
			result = append(result, strings.Join(operations, ",")+" "+resource+" "+pattern+" "+name)
		}
		return result
	}
	platform := []string{
		"All transactionalId prefix changeport.connect-", "All transactionalId literal connect-cluster-changeport.connect",
		"All topic prefix changeport.", "All group prefix changeport.", "Write,Create,Delete,Alter,AlterConfigs topic prefix __",
	}
	if got := denied(acme); !slices.Equal(got, platform) {
		t.Errorf("without sources, the customer's user is denied %v, want %v", got, platform)
	}
	spec := acme
	spec.Sources = sources
	want := append(slices.Clone(platform),
		"Write,Create,Delete,Alter,AlterConfigs topic prefix app.", "Write,Create,Delete,Alter,AlterConfigs topic prefix billing.")
	if got := denied(spec); !slices.Equal(got, want) {
		t.Errorf("with sources, the customer's user is denied %v, want %v", got, want)
	}
}

// The Snowflake sink runs while the customer has destinations as well as
// sources, as its own user, which reads only the sources' topics and
// commits only the destinations' groups, and may read only the
// destinations' key Secrets.
func TestRenderSnowflakeSink(t *testing.T) {
	spec := Spec{CustomerID: "acme", Profile: DevProfile, Platform: KindPlatform, Sources: sources, Destinations: []Destination{{Name: "warehouse", Source: "app"}}, KubernetesAPI: kindAPIServer}
	objects := renderSpec(t, spec)
	for _, kind := range []string{"KafkaUser", "ServiceAccount", "Role", "RoleBinding", "Deployment", "NetworkPolicy"} {
		if labels := objectNamed(t, objects, kind, Sink).GetLabels(); labels[PartLabel] != PartCDC {
			t.Errorf("%s %s is not pruned with the CDC runtime: %v", kind, Sink, labels)
		}
	}
	rules, _, _ := unstructured.NestedSlice(objectNamed(t, objects, "Role", Sink).Object, "rules")
	var secrets []string
	for _, r := range rules {
		rule, _ := r.(map[string]any)
		if resources, _, _ := unstructured.NestedStringSlice(rule, "resources"); slices.Contains(resources, "secrets") {
			secrets, _, _ = unstructured.NestedStringSlice(rule, "resourceNames")
		}
	}
	if strings.Join(secrets, " ") != "changeport-snowflake-key-warehouse changeport-connect-sources" {
		t.Errorf("the sink may read the Secrets %v, want only the destination's key and the sources' passwords", secrets)
	}
	// Only the topics of the sources the destinations deliver, of those the
	// customer has.
	granted := func(spec Spec) string {
		sinkACLs, _, _ := unstructured.NestedSlice(kafkaUser(t, renderSpec(t, spec), Sink).Object, "spec", "authorization", "acls")
		var granted []string
		for _, a := range sinkACLs {
			acl, _ := a.(map[string]any)
			name, _, _ := unstructured.NestedString(acl, "resource", "name")
			operations, _, _ := unstructured.NestedStringSlice(acl, "operations")
			granted = append(granted, name+" "+strings.Join(operations, ","))
		}
		return strings.Join(granted, "; ")
	}
	if got := granted(spec); got != "app. Describe,Read; changeport.sink. Describe,Read" {
		t.Errorf("the sink's user may %s", got)
	}
	both := spec
	both.Destinations = []Destination{{Name: "lake", Source: "billing"}, {Name: "warehouse", Source: "app"}, {Name: "mart", Source: "app"}}
	if got := granted(both); got != "app. Describe,Read; billing. Describe,Read; changeport.sink. Describe,Read" {
		t.Errorf("with destinations of both sources, the sink's user may %s", got)
	}
	gone := spec
	gone.Destinations = []Destination{{Name: "warehouse", Source: "deleted"}}
	if got := granted(gone); got != "changeport.sink. Describe,Read" {
		t.Errorf("with a destination of a source the customer does not have, the sink's user may %s", got)
	}
	// The customer's user, denied the platform's groups, cannot move the
	// sink's copies of its positions (CHA-86).
	adminACLs, _, _ := unstructured.NestedSlice(kafkaUser(t, objects, AdminUser).Object, "spec", "authorization", "acls")
	denied := slices.ContainsFunc(adminACLs, func(a any) bool {
		acl, _ := a.(map[string]any)
		kind, _, _ := unstructured.NestedString(acl, "type")
		resource, _, _ := unstructured.NestedString(acl, "resource", "type")
		name, _, _ := unstructured.NestedString(acl, "resource", "name")
		return kind == "deny" && resource == "group" && strings.HasPrefix(SinkGroupPrefix, name)
	})
	if !denied {
		t.Errorf("the customer's user may use the sink's groups %s*", SinkGroupPrefix)
	}
	containers, _, _ := unstructured.NestedSlice(objectNamed(t, objects, "Deployment", Sink).Object, "spec", "template", "spec", "containers")
	args, _, _ := unstructured.NestedStringSlice(containers[0].(map[string]any), "args")
	if want := "-namespace=customer-acme -bootstrap=acme-kafka-bootstrap.customer-acme.svc:9093 -registry-url=http://changeport-registry:8080 -allow-private-databases"; strings.Join(args, " ") != want {
		t.Errorf("sink args = %v", args)
	}

	// Without destinations, or the sink's image, there is no sink: a Role
	// without the destinations' Secrets would let it read every Secret.
	withoutDestinations := spec
	withoutDestinations.Destinations = nil
	withoutImage := spec
	withoutImage.Platform.SinkImage = ""
	for name, s := range map[string]Spec{"without destinations": withoutDestinations, "without the image": withoutImage} {
		for _, obj := range renderSpec(t, s) {
			if obj.GetName() == Sink {
				t.Errorf("%s renders %s %s", name, obj.GetKind(), obj.GetName())
			}
		}
	}
}

// The sink counts the rows of the Postgres sources its destinations deliver
// (docs/snowflake.md, Row counts): it reaches their databases' ports on the
// internet, and reads their passwords. A customer who only has destinations
// of custom sources gives it neither.
func TestTheSinkReachesTheDatabasesItCounts(t *testing.T) {
	at := func(name string, port int) Source {
		connector := *sources[0].Connector
		connector.Name, connector.Port = name+"-x1y2z3", port
		return Source{Name: name, Connector: &connector}
	}
	spec := Spec{
		CustomerID: "acme", Profile: ProductionProfile, Platform: EKSProdPlatform, KubernetesAPI: kindAPIServer,
		Sources:       []Source{at("app", 6432), at("billing", 5432), at("crm", 6432), at("unread", 7432), {Name: "pending"}},
		CustomSources: []CustomSource{{Name: "shop", Topics: []string{"orders"}}},
		Destinations:  []Destination{{Name: "custom", CustomSource: "shop", Topics: []string{"orders"}}},
	}
	spec.Platform.ConnectImage, spec.Platform.SinkImage = "connect", "sink"
	access := func(spec Spec) (ports []string, private, password bool) {
		objects := renderSpec(t, spec)
		egress, _, _ := unstructured.NestedSlice(objectNamed(t, objects, "NetworkPolicy", Sink).Object, "spec", "egress")
		for _, e := range egress {
			rule, _ := e.(map[string]any)
			to, _, _ := unstructured.NestedSlice(rule, "to")
			for _, peer := range to {
				if cidr, _, _ := unstructured.NestedString(peer.(map[string]any), "ipBlock", "cidr"); cidr == "0.0.0.0/0" {
					except, _, _ := unstructured.NestedStringSlice(peer.(map[string]any), "ipBlock", "except")
					if !slices.Equal(except, privateRanges) {
						t.Errorf("the sink reaches the internet except %v, want %v", except, privateRanges)
					}
					open, _, _ := unstructured.NestedSlice(rule, "ports")
					for _, p := range open {
						ports = append(ports, fmt.Sprint(p.(map[string]any)["port"]))
					}
				}
				if name, _, _ := unstructured.NestedString(peer.(map[string]any), "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name"); name == "source-postgres" {
					private = true
				}
			}
		}
		rules, _, _ := unstructured.NestedSlice(objectNamed(t, objects, "Role", Sink).Object, "rules")
		for _, r := range rules {
			names, _, _ := unstructured.NestedStringSlice(r.(map[string]any), "resourceNames")
			password = password || slices.Contains(names, ConnectSourcesSecret)
		}
		return ports, private, password
	}
	if ports, private, password := access(spec); strings.Join(ports, " ") != "443 80" || private || password {
		t.Errorf("for a custom source, the sink reaches the ports %v, private databases %v, and reads the passwords %v", ports, private, password)
	}
	for _, source := range []string{"app", "billing", "crm", "pending"} {
		spec.Destinations = append(spec.Destinations, Destination{Name: "of-" + source, Source: source})
	}
	if ports, private, password := access(spec); strings.Join(ports, " ") != "443 80 5432 6432" || private || !password {
		t.Errorf("for Postgres sources, the sink reaches the ports %v, private databases %v, and reads the passwords %v", ports, private, password)
	}
	// On kind, a database of the cluster stands in for customers'.
	spec.Profile, spec.Platform = DevProfile, KindPlatform
	if _, private, _ := access(spec); !private {
		t.Error("on kind, the sink does not reach the databases that stand in for customers'")
	}
	spec.Destinations = spec.Destinations[:1]
	if _, private, _ := access(spec); private {
		t.Error("on kind, the sink reaches databases it does not count")
	}
}

func TestSpecRefusesDestinationsNoSecretCanBeNamedFor(t *testing.T) {
	for _, destinations := range [][]Destination{
		{{Name: "Warehouse", Source: "app"}},
		{{Name: "warehouse", Source: "app"}, {Name: "warehouse", Source: "billing"}},
		{{Name: "", Source: "app"}},
		{{Name: "warehouse"}},
	} {
		spec := Spec{CustomerID: "acme", Profile: DevProfile, Platform: KindPlatform, Sources: sources, Destinations: destinations}
		if err := spec.Validate(); err == nil {
			t.Errorf("destinations %v are valid", destinations)
		}
	}
}

// Removing the last destination removes all of the sink, and nothing else of
// the CDC runtime.
func TestReconcilePrunesTheSinkWithTheLastDestination(t *testing.T) {
	cluster := newFakeCluster()
	addKubernetesAPI(cluster, "172.19.0.5")
	p := testProvisioner(cluster)
	spec := acme
	spec.Sources, spec.Destinations = sources, []Destination{{Name: "lake", Source: "billing"}, {Name: "warehouse", Source: "app"}}
	provision(t, p, spec)

	// One destination fewer narrows the Secrets the sink may read.
	spec.Destinations = []Destination{{Name: "warehouse", Source: "app"}}
	provision(t, p, spec)
	if len(cluster.deleted) != 0 {
		t.Errorf("removing one of two destinations deleted %v", cluster.deleted)
	}
	rules, _, _ := unstructured.NestedSlice(cluster.objects[fakeKey(roleGVK, spec.Namespace(), Sink)].Object, "rules")
	if names, _, _ := unstructured.NestedStringSlice(rules[len(rules)-1].(map[string]any), "resourceNames"); !slices.Equal(names, []string{"changeport-snowflake-key-warehouse", ConnectSourcesSecret}) {
		t.Errorf("the sink may read %v", names)
	}

	spec.Destinations = nil
	provision(t, p, spec)
	slices.Sort(cluster.deleted)
	want := []string{
		"Deployment:customer-acme/changeport-sink", "KafkaUser:customer-acme/changeport-sink", "NetworkPolicy:customer-acme/changeport-sink",
		"Role:customer-acme/changeport-sink", "RoleBinding:customer-acme/changeport-sink", "ServiceAccount:customer-acme/changeport-sink",
	}
	if !slices.Equal(cluster.deleted, want) {
		t.Errorf("deleted %v, want %v", cluster.deleted, want)
	}
}
