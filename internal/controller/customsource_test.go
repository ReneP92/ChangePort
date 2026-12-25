package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/customsource"
	"github.com/ReneP92/changeport/internal/registrygateway"
	"github.com/ReneP92/changeport/internal/schemaregistry"
)

type fakeTopics struct {
	topics map[string]customsource.TopicState
	err    error
}

func (f *fakeTopics) Describe(_ context.Context, _ string, names []string) (map[string]customsource.TopicState, error) {
	if f.err != nil {
		return nil, f.err
	}
	found := map[string]customsource.TopicState{}
	for _, name := range names {
		if state, ok := f.topics[name]; ok {
			found[name] = state
		}
	}
	return found, nil
}

type fakeSubjects struct {
	// versions are each subject's schemas, oldest first.
	versions map[string][]schemaregistry.RegisteredSchema
	held     []string
	err      error
}

func (f *fakeSubjects) Subjects(context.Context, string) ([]string, error) {
	if f.err != nil {
		return nil, f.err
	}
	var subjects []string
	for subject := range f.versions {
		subjects = append(subjects, subject)
	}
	slices.Sort(subjects)
	return subjects, nil
}

func (f *fakeSubjects) Schemas(_ context.Context, _ string, subject string) ([]schemaregistry.RegisteredSchema, error) {
	return f.versions[subject], f.err
}

func (f *fakeSubjects) HoldFullyCompatible(_ context.Context, _ string, subject string) error {
	if f.err != nil {
		return f.err
	}
	f.held = append(f.held, subject)
	return nil
}

func newCustomSource() *v1alpha1.CustomSource {
	return &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: "shop", Generation: 1},
		Spec:       v1alpha1.CustomSourceSpec{ID: "x1y2z3", Topics: []string{"orders", "payments"}},
	}
}

// userSecret is the Secret Strimzi writes a custom source's password into.
func userSecret(created time.Time) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: sourcesNamespaceName, Name: "source-shop", UID: types.UID("uid-" + created.Format(time.RFC3339)),
		CreationTimestamp: metav1.NewTime(created),
	}, Data: map[string][]byte{"password": []byte("secret")}}
}

func sourceUser() *unstructured.Unstructured {
	user := &unstructured.Unstructured{}
	user.SetAPIVersion("kafka.strimzi.io/v1")
	user.SetKind("KafkaUser")
	user.SetNamespace(sourcesNamespaceName)
	user.SetName("source-shop")
	return user
}

var freshTopics = map[string]customsource.TopicState{"orders": {Ends: map[int32]int64{0: 12, 1: 7}}, "payments": {Ends: map[int32]int64{0: 0}}}

func newCustomSourceReconciler(t *testing.T, topics *fakeTopics, subjects *fakeSubjects, objects ...client.Object) (*CustomSourceReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&v1alpha1.CustomSource{}).Build()
	return &CustomSourceReconciler{
		Client: c, Topics: topics, Registry: subjects, PollInterval: pollInterval,
		Now: func() time.Time { return testNow },
	}, c
}

func reconcileCustomSource(t *testing.T, r *CustomSourceReconciler) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: sourcesNamespaceName, Name: "shop"}})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func getCustomSource(t *testing.T, c client.Client) *v1alpha1.CustomSource {
	t.Helper()
	var source v1alpha1.CustomSource
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "shop"}, &source); err != nil {
		t.Fatal(err)
	}
	return &source
}

func customSourceReady(t *testing.T, source *v1alpha1.CustomSource) metav1.Condition {
	t.Helper()
	condition := meta.FindStatusCondition(source.Status.Conditions, v1alpha1.ConditionReady)
	if condition == nil {
		t.Fatalf("no Ready condition: %+v", source.Status)
	}
	return *condition
}

func joined(source *v1alpha1.CustomSource) []string {
	var names []string
	for _, topic := range source.Status.Topics {
		names = append(names, topic.Name)
	}
	return names
}

func TestCustomSourceWaitsForItsUser(t *testing.T) {
	subjects := &fakeSubjects{}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, subjects, newCustomSource())
	if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v while the user's Secret is missing", result.RequeueAfter)
	}
	source := getCustomSource(t, c)
	if !slices.Contains(source.Finalizers, v1alpha1.CustomSourceFinalizer) || source.Status.User != "source-shop" || source.Status.Phase != v1alpha1.CustomSourcePending {
		t.Errorf("finalizers %v, user %q, phase %q", source.Finalizers, source.Status.User, source.Status.Phase)
	}
	if ready := customSourceReady(t, source); ready.Reason != v1alpha1.CustomSourceReasonWaitingForUser || ready.Message != "Waiting for Kafka to make user source-shop's password." {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}
	// The topics join meanwhile.
	if got := joined(source); !slices.Equal(got, []string{"orders", "payments"}) {
		t.Errorf("joined topics = %v", got)
	}
}

func TestCustomSourceTopicsJoin(t *testing.T) {
	subjects := &fakeSubjects{}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, subjects, newCustomSource(), userSecret(testNow.Add(-time.Hour)))
	if result := reconcileCustomSource(t, r); result.RequeueAfter != 0 {
		t.Errorf("requeue after %v once ready", result.RequeueAfter)
	}
	source := getCustomSource(t, c)
	ready := customSourceReady(t, source)
	if source.Status.Phase != v1alpha1.CustomSourceReady || ready.Status != metav1.ConditionTrue || ready.Message != "Writes 2 topics as user source-shop." || source.Status.ObservedGeneration != 1 {
		t.Errorf("phase %q, Ready = %s %q, observed %d", source.Status.Phase, ready.Status, ready.Message, source.Status.ObservedGeneration)
	}
	// Each topic joins where its partitions end, with its values held fully
	// compatible from their first version.
	want := []v1alpha1.CustomSourceTopic{
		{Name: "orders", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 12}, {Partition: 1, Offset: 7}}},
		{Name: "payments", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 0}}},
	}
	if !slices.EqualFunc(source.Status.Topics, want, func(a, b v1alpha1.CustomSourceTopic) bool {
		return a.Name == b.Name && slices.Equal(a.JoinedAt, b.JoinedAt)
	}) {
		t.Errorf("topics = %+v, want %+v", source.Status.Topics, want)
	}
	if !slices.Equal(subjects.held, []string{"orders-value", "payments-value"}) {
		t.Errorf("held fully compatible: %v", subjects.held)
	}

	// A topic joins once; one taken off leaves.
	source.Spec.Topics = []string{"orders"}
	source.Generation = 2
	if err := c.Update(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	if got := getCustomSource(t, c); !slices.Equal(joined(got), []string{"orders"}) || got.Status.Topics[0].JoinedAt[0].Offset != 12 || len(subjects.held) != 2 {
		t.Errorf("topics = %+v, held %v", got.Status.Topics, subjects.held)
	}
}

// Versions of a value that read each other's data both ways, as adding a
// field with a default does, and those that don't.
const (
	orderV1         = `{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}]}`
	orderV2         = `{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}, {"name": "note", "type": "string", "default": ""}]}`
	orderV2Breaking = `{"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}, {"name": "qty", "type": "int"}]}`
)

func TestCustomSourceRefusesTopics(t *testing.T) {
	key := schemaregistry.RegisteredSchema{ID: 1, Version: 1, Schema: `{"type": "record", "name": "Key", "fields": [{"name": "id", "type": "long"}]}`}
	otherKey := schemaregistry.RegisteredSchema{ID: 2, Version: 2, Schema: `{"type": "record", "name": "Key", "fields": [{"name": "id", "type": "string"}]}`}
	for _, test := range []struct {
		name     string
		topics   map[string]customsource.TopicState
		versions map[string][]schemaregistry.RegisteredSchema
		postgres string
		want     string
	}{
		{name: "a topic that does not exist", topics: map[string]customsource.TopicState{"payments": {}}, want: "Topic orders does not exist. Create it, and it joins the source."},
		{name: "a compacted topic", topics: map[string]customsource.TopicState{"orders": {Compacted: true}, "payments": {}}, want: "Topic orders is compacted, and a source's topics keep every message."},
		{name: "a Postgres source's topic", topics: freshTopics, postgres: "orders", want: ""},
		{
			name: "a key with two versions", topics: freshTopics, versions: map[string][]schemaregistry.RegisteredSchema{"orders-key": {key, otherKey}},
			want: "The key of topic orders has 2 schema versions, and a source's topic keeps one.",
		},
		{
			name: "a subject of another naming", topics: freshTopics, versions: map[string][]schemaregistry.RegisteredSchema{"orders-shop.Order": {key}},
			want: "Topic orders has schemas under orders-shop.Order, and a source's topic has them only under orders-key and orders-value.",
		},
		{
			name: "values that break each other", topics: freshTopics,
			versions: map[string][]schemaregistry.RegisteredSchema{"orders-value": {{ID: 3, Version: 1, Schema: orderV1}, {ID: 4, Version: 2, Schema: orderV2}, {ID: 5, Version: 4, Schema: orderV2Breaking}}},
			want:     "Versions 1 and 4 of orders-value can't each read what the other wrote, and a source's topic keeps every version readable both ways.",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			subjects := &fakeSubjects{versions: test.versions}
			objects := []client.Object{newCustomSource(), userSecret(testNow.Add(-time.Hour))}
			if test.postgres != "" {
				objects = append(objects, &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: test.postgres}})
				test.topics = map[string]customsource.TopicState{"orders.public.items": {}, "payments": {}}
				source := objects[0].(*v1alpha1.CustomSource)
				source.Spec.Topics = []string{"orders.public.items", "payments"}
				test.want = "Topic orders.public.items starts with orders., the prefix of Postgres source orders, and only that source writes it."
			}
			r, c := newCustomSourceReconciler(t, &fakeTopics{topics: test.topics}, subjects, objects...)
			if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
				t.Errorf("requeue after %v with a topic refused", result.RequeueAfter)
			}
			source := getCustomSource(t, c)
			ready := customSourceReady(t, source)
			if ready.Status != metav1.ConditionFalse || ready.Reason != v1alpha1.CustomSourceReasonTopicRefused || ready.Message != test.want {
				t.Errorf("Ready = %s %s %q, want %q", ready.Status, ready.Reason, ready.Message, test.want)
			}
			// The other topic joins all the same.
			if got := joined(source); !slices.Equal(got, []string{"payments"}) || source.Status.Phase != v1alpha1.CustomSourcePending {
				t.Errorf("joined %v, phase %q", got, source.Status.Phase)
			}
		})
	}

	// Values that read each other's data, and one key version, join.
	subjects := &fakeSubjects{versions: map[string][]schemaregistry.RegisteredSchema{"orders-key": {key}, "orders-value": {{ID: 3, Version: 1, Schema: orderV1}, {ID: 4, Version: 2, Schema: orderV2}}, "orders.v2-value": {{ID: 6, Version: 1, Schema: orderV1}}}}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, subjects, newCustomSource(), userSecret(testNow.Add(-time.Hour)))
	reconcileCustomSource(t, r)
	if got := getCustomSource(t, c); got.Status.Phase != v1alpha1.CustomSourceReady {
		t.Errorf("phase %q, Ready %+v, want compatible schemas to join", got.Status.Phase, got.Status.Conditions)
	}
}

// A source with a topic joined, that cannot check another, says what it
// cannot reach, in words: the error is the operators', in the log.
func TestCustomSourceSaysWhatItCannotReach(t *testing.T) {
	joined := func() *v1alpha1.CustomSource {
		source := newCustomSource()
		source.Status.Topics = []v1alpha1.CustomSourceTopic{{Name: "orders", JoinedAt: []v1alpha1.PartitionOffset{{Partition: 0, Offset: 0}}}}
		return source
	}
	r, c := newCustomSourceReconciler(t, &fakeTopics{err: errors.New("dial tcp: i/o timeout")}, &fakeSubjects{}, joined(), userSecret(testNow.Add(-time.Hour)))
	if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v", result.RequeueAfter)
	}
	if ready := customSourceReady(t, getCustomSource(t, c)); ready.Reason != v1alpha1.CustomSourceReasonUnreachable ||
		ready.Message != "Changeport can't read the source's topics right now. It keeps trying." {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}
	r, c = newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{err: errors.New("connection refused")}, joined(), userSecret(testNow.Add(-time.Hour)))
	reconcileCustomSource(t, r)
	if ready := customSourceReady(t, getCustomSource(t, c)); ready.Reason != v1alpha1.CustomSourceReasonUnreachable ||
		ready.Message != "Changeport can't reach the schema registry right now. It keeps trying." {
		t.Errorf("Ready = %s %q", ready.Reason, ready.Message)
	}
}

// A customer's first source brings up Changeport's own user that reads the
// sources' topics, and the schema registry: until a topic has joined, what
// is not there yet is the source starting, not out of reach.
func TestCustomSourceStartsWhileItsRuntimeStarts(t *testing.T) {
	missing := fmt.Errorf("get the certificate of user changeport-sources: %w",
		apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "changeport-sources"))
	for _, c := range []struct {
		name     string
		topics   *fakeTopics
		subjects *fakeSubjects
	}{
		{"Changeport's own user", &fakeTopics{err: missing}, &fakeSubjects{}},
		{"the schema registry", &fakeTopics{topics: freshTopics}, &fakeSubjects{err: errors.New("dial tcp 10.96.0.12:8080: connection refused")}},
	} {
		r, client := newCustomSourceReconciler(t, c.topics, c.subjects, newCustomSource(), userSecret(testNow.Add(-time.Hour)))
		if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
			t.Errorf("%s: requeue after %v", c.name, result.RequeueAfter)
		}
		if ready := customSourceReady(t, getCustomSource(t, client)); ready.Reason != v1alpha1.CustomSourceReasonStarting ||
			ready.Message != "Changeport is setting up the source's topics." {
			t.Errorf("%s: Ready = %s %q", c.name, ready.Reason, ready.Message)
		}
	}
}

func TestCustomSourceRotatesItsPassword(t *testing.T) {
	created := testNow.Add(-time.Hour)
	source := newCustomSource()
	asked := testNow.Add(-time.Minute).Format(time.RFC3339)
	source.Annotations = map[string]string{v1alpha1.RotatePasswordAnnotation: asked}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{}, source, userSecret(created))

	// The old password goes.
	if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v while rotating", result.RequeueAfter)
	}
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "source-shop"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("the old password's Secret: %v, want deleted", err)
	}
	got := getCustomSource(t, c)
	if ready := customSourceReady(t, got); ready.Reason != v1alpha1.CustomSourceReasonRotatingPassword || got.Status.PasswordRotation != asked || got.Status.PasswordRotatedAt != nil {
		t.Errorf("Ready = %s, rotation %q at %v", ready.Reason, got.Status.PasswordRotation, got.Status.PasswordRotatedAt)
	}

	// A read of the cache right after may still show the old password,
	// which is not the new one.
	if err := c.Create(t.Context(), userSecret(created)); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	if got := getCustomSource(t, c); customSourceReady(t, got).Reason != v1alpha1.CustomSourceReasonRotatingPassword || got.Status.PasswordRotatedAt != nil {
		t.Errorf("the old password counts as the new one: %+v", got.Status)
	}
	if err := c.Delete(t.Context(), userSecret(created)); client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}

	// Strimzi writes a new one, which the source notes.
	renewed := testNow.Add(-30 * time.Second)
	if err := c.Create(t.Context(), userSecret(renewed)); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	got = getCustomSource(t, c)
	if ready := customSourceReady(t, got); ready.Status != metav1.ConditionTrue || got.Status.PasswordRotatedAt == nil || !got.Status.PasswordRotatedAt.Time.Equal(renewed) {
		t.Errorf("Ready = %s %q, rotated at %v, want %v", ready.Status, ready.Message, got.Status.PasswordRotatedAt, renewed)
	}
	// Asking once rotates once.
	reconcileCustomSource(t, r)
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "source-shop"}, &corev1.Secret{}); err != nil {
		t.Errorf("the new password's Secret: %v, want kept", err)
	}
}

// A request from before the password changes nothing; one from the future
// changes nothing until its time, when the source is looked at again.
func TestCustomSourceKeepsAPasswordNewerThanTheRequest(t *testing.T) {
	for name, test := range map[string]struct {
		asked   time.Time
		requeue time.Duration
	}{
		"older":  {testNow.Add(-2 * time.Hour), 0},
		"future": {testNow.Add(5 * time.Second), 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			source := newCustomSource()
			source.Annotations = map[string]string{v1alpha1.RotatePasswordAnnotation: test.asked.Format(time.RFC3339)}
			r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{}, source, userSecret(testNow.Add(-time.Hour)))
			if result := reconcileCustomSource(t, r); result.RequeueAfter != test.requeue {
				t.Errorf("requeue after %v, want %v", result.RequeueAfter, test.requeue)
			}
			if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "source-shop"}, &corev1.Secret{}); err != nil {
				t.Errorf("the password's Secret: %v, want kept", err)
			}
			if got := getCustomSource(t, c); got.Status.Phase != v1alpha1.CustomSourceReady {
				t.Errorf("phase %q", got.Status.Phase)
			}
		})
	}
}

// A request made while the Secret is gone, between Strimzi's writes, still
// takes a password made before it once one shows up.
func TestCustomSourceRotatesAPasswordItSawLate(t *testing.T) {
	source := newCustomSource()
	asked := testNow.Add(-time.Minute)
	source.Annotations = map[string]string{v1alpha1.RotatePasswordAnnotation: asked.Format(time.RFC3339)}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{}, source)
	reconcileCustomSource(t, r)
	if err := c.Create(t.Context(), userSecret(asked.Add(-10*time.Second))); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "source-shop"}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("the password made before the request: %v, want deleted", err)
	}
	renewed := testNow.Add(-30 * time.Second)
	if err := c.Create(t.Context(), userSecret(renewed)); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	if got := getCustomSource(t, c); got.Status.PasswordRotatedAt == nil || !got.Status.PasswordRotatedAt.Time.Equal(renewed) {
		t.Errorf("rotated at %v, want %v", got.Status.PasswordRotatedAt, renewed)
	}
}

func TestDeletedCustomSourceWaitsForItsUser(t *testing.T) {
	source := newCustomSource()
	source.Finalizers = []string{v1alpha1.CustomSourceFinalizer}
	source.DeletionTimestamp = &metav1.Time{Time: testNow}
	subjects := &fakeSubjects{}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, subjects, source, sourceUser())
	if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
		t.Errorf("requeue after %v while the user is there", result.RequeueAfter)
	}
	got := getCustomSource(t, c)
	if ready := customSourceReady(t, got); got.Status.Phase != v1alpha1.CustomSourceDeleting || ready.Reason != v1alpha1.CustomSourceReasonDeleting ||
		!strings.Contains(ready.Message, "user source-shop") {
		t.Errorf("phase %q, Ready = %s %q", got.Status.Phase, ready.Reason, ready.Message)
	}
	if err := c.Delete(t.Context(), sourceUser()); err != nil {
		t.Fatal(err)
	}
	reconcileCustomSource(t, r)
	if err := c.Get(t.Context(), types.NamespacedName{Namespace: sourcesNamespaceName, Name: "shop"}, &v1alpha1.CustomSource{}); !apierrors.IsNotFound(err) {
		t.Errorf("the source: %v, want gone", err)
	}
	// Its topics' rules stay.
	if len(subjects.held) != 0 {
		t.Errorf("the registry was changed: %v", subjects.held)
	}
}

type fakeGateways struct {
	accept bool
	err    error
	asked  []registrygateway.KnownSource
}

func (f *fakeGateways) Accept(_ context.Context, _ string, source registrygateway.KnownSource) (bool, error) {
	f.asked = append(f.asked, source)
	return f.accept, f.err
}

// A source is ready once the registry gateways accept it, and stays so
// while they roll for another; a new topic or a new password has them asked
// again.
func TestCustomSourceWaitsForTheRegistryGateways(t *testing.T) {
	source := newCustomSource()
	gateways := &fakeGateways{}
	r, c := newCustomSourceReconciler(t, &fakeTopics{topics: freshTopics}, &fakeSubjects{}, source, userSecret(testNow.Add(-time.Hour)))
	r.Gateways = gateways
	waits := func(when string) {
		t.Helper()
		gateways.accept = false
		if result := reconcileCustomSource(t, r); result.RequeueAfter != pollInterval {
			t.Errorf("%s: requeue after %v while the gateways don't accept the source", when, result.RequeueAfter)
		}
		got := getCustomSource(t, c)
		if ready := customSourceReady(t, got); ready.Reason != v1alpha1.CustomSourceReasonWaitingForRegistry || got.Status.Phase != v1alpha1.CustomSourcePending ||
			!strings.Contains(ready.Message, "user source-shop") {
			t.Fatalf("%s: phase %q, Ready = %s %q", when, got.Status.Phase, ready.Reason, ready.Message)
		}
	}
	becomesReady := func(when string) {
		t.Helper()
		gateways.accept = true
		reconcileCustomSource(t, r)
		if ready := customSourceReady(t, getCustomSource(t, c)); ready.Status != metav1.ConditionTrue {
			t.Fatalf("%s: Ready = %s %q", when, ready.Reason, ready.Message)
		}
	}

	waits("a new source")
	becomesReady("a new source")
	want := registrygateway.KnownSource{Name: "shop", Topics: []string{"orders", "payments"}, Digest: registrygateway.PasswordDigest([]byte("secret"))}
	if asked := gateways.asked[0]; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked the gateways for %+v, want %+v", asked, want)
	}

	gateways.accept, gateways.asked = false, nil
	reconcileCustomSource(t, r)
	if ready := customSourceReady(t, getCustomSource(t, c)); ready.Status != metav1.ConditionTrue || len(gateways.asked) != 0 {
		t.Errorf("a ready source asks the gateways again: Ready = %s %q", ready.Reason, ready.Message)
	}

	changed := getCustomSource(t, c)
	changed.Spec.Topics = []string{"orders"}
	changed.Generation++
	if err := c.Update(t.Context(), changed); err != nil {
		t.Fatal(err)
	}
	waits("changed topics")
	becomesReady("changed topics")

	// Strimzi may have made the password asked for before the controller
	// sees the request.
	rotated := getCustomSource(t, c)
	rotated.Annotations = map[string]string{v1alpha1.RotatePasswordAnnotation: testNow.Add(-2 * time.Hour).Format(time.RFC3339)}
	if err := c.Update(t.Context(), rotated); err != nil {
		t.Fatal(err)
	}
	waits("a new password")
	becomesReady("a new password")
}

// A topic a Postgres source's prefix has since covered is not the custom
// source's at the gateways either, which must not hold it up.
func TestCustomSourceDoesNotWaitForATopicThatIsAPostgresSources(t *testing.T) {
	source := newCustomSource()
	source.Spec.Topics = []string{"orders", "db.orders"}
	source.Status.Topics = []v1alpha1.CustomSourceTopic{{Name: "orders"}, {Name: "db.orders"}}
	postgres := &v1alpha1.PostgresSource{ObjectMeta: metav1.ObjectMeta{Namespace: sourcesNamespaceName, Name: "db"}}
	gateways := &fakeGateways{accept: true}
	r, _ := newCustomSourceReconciler(t, &fakeTopics{}, &fakeSubjects{}, source, postgres, userSecret(testNow.Add(-time.Hour)))
	r.Gateways = gateways
	reconcileCustomSource(t, r)
	if len(gateways.asked) != 1 || !slices.Equal(gateways.asked[0].Topics, []string{"orders"}) {
		t.Errorf("asked the gateways for %+v, want topic orders alone", gateways.asked)
	}
}
