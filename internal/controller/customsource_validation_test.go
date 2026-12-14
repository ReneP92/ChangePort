package controller

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/topics"
)

func validCustomSource(namespace, name string) *v1alpha1.CustomSource {
	return &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec:       v1alpha1.CustomSourceSpec{ID: "x1y2z3", Topics: []string{"orders", "Shop.Order-Lines_v2"}},
	}
}

// The API server accepts exactly the names internal/cdc does, as a custom
// source's name follows a Postgres source's rules.
func TestCustomSourceNamesMatchInternalCDC(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	for _, name := range []string{
		"app", "app-db", "admin", strings.Repeat("a", 40), strings.Repeat("a", 41), "1app", "app-", "changeport", "strimzi-x", "connect-app", "connector",
	} {
		t.Run(name, func(t *testing.T) {
			err := c.Create(t.Context(), validCustomSource(namespace, name))
			wantValid := cdc.ValidateName(name) == nil
			if wantValid && err != nil {
				t.Errorf("Create(%q) = %v, but internal/cdc accepts the name", name, err)
			}
			if !wantValid && !apierrors.IsInvalid(err) {
				t.Errorf("Create(%q) = %v, but internal/cdc refuses the name", name, err)
			}
		})
	}
}

// The API server accepts exactly the topic names internal/topics does,
// which the console checks first.
func TestCustomSourceTopicsMatchInternalTopics(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	for i, topic := range []string{
		"orders", "Orders.v2", "a_b-c", strings.Repeat("t", 200), strings.Repeat("t", 201), ".", "..", "...", "a b", "a/b", "é",
		"_hidden", "__consumer_offsets", "changeport.x", "ChangePort.x", "strimzi-x", "connect-configs", "connector",
	} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			source := validCustomSource(namespace, fmt.Sprintf("topic-%d", i))
			source.Spec.Topics = []string{topic}
			err := c.Create(t.Context(), source)
			wantValid := topics.ValidateName(topic) == nil
			if wantValid && err != nil {
				t.Errorf("Create(%q) = %v, but internal/topics accepts the name", topic, err)
			}
			if !wantValid && !apierrors.IsInvalid(err) {
				t.Errorf("Create(%q) = %v, but internal/topics refuses the name", topic, err)
			}
		})
	}
}

func TestCustomSourceValidation(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	tooMany := make([]string, v1alpha1.MaxCustomSourceTopics+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("t%d", i)
	}
	tests := []struct {
		name   string
		change func(*v1alpha1.CustomSource)
		want   string
	}{
		{"an ID that is not one", func(s *v1alpha1.CustomSource) { s.Spec.ID = "X1Y2Z3" }, "spec.id"},
		{"no topics", func(s *v1alpha1.CustomSource) { s.Spec.Topics = nil }, "spec.topics"},
		{"too many topics", func(s *v1alpha1.CustomSource) { s.Spec.Topics = tooMany }, "spec.topics: Too many: 51: must have at most 50 items"},
		{"a topic twice", func(s *v1alpha1.CustomSource) { s.Spec.Topics = append(s.Spec.Topics, "orders") }, "spec.topics[2]: Duplicate value"},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := validCustomSource(namespace, fmt.Sprintf("invalid-%d", i))
			test.change(source)
			if err := c.Create(t.Context(), source); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), test.want) {
				t.Errorf("Create() error = %v, want it invalid with %q", err, test.want)
			}
		})
	}

	t.Run("changes", func(t *testing.T) {
		source := validCustomSource(namespace, "changes")
		if err := c.Create(t.Context(), source); err != nil {
			t.Fatal(err)
		}
		source.Spec.Topics = []string{"orders", "invoices"}
		if err := c.Update(t.Context(), source); err != nil {
			t.Fatalf("Update() = %v, want topics to change", err)
		}
		changed := source.DeepCopy()
		changed.Spec.ID = "a1b2c3"
		if err := c.Update(t.Context(), changed); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "the ID cannot change") {
			t.Errorf("Update() error = %v, want the ID refused", err)
		}
	})
}
