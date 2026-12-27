package controller

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/snowflake"
)

func validDestination(namespace, name string) *v1alpha1.SnowflakeDestination {
	return &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID:        "a1b2c3",
			Source:    "app",
			Account:   "ACME-PROD",
			Database:  "ANALYTICS",
			Schema:    "APP",
			Warehouse: "CHANGEPORT_WH",
			Tables:    []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}, {Schema: "Sales", Name: "Order Lines"}},
		},
	}
}

// validCustomDestination is a destination of a custom source's topics.
func validCustomDestination(namespace, name string) *v1alpha1.SnowflakeDestination {
	destination := validDestination(namespace, name)
	destination.Spec.Source, destination.Spec.Tables = "", nil
	destination.Spec.CustomSource, destination.Spec.Topics = "shop", []string{"orders", "orders.v2"}
	return destination
}

func TestSnowflakeDestinationDefaults(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	destination := validDestination(sourcesNamespace(t, c), "app-snowflake")
	if err := c.Create(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	spec := destination.Spec
	if spec.Deletes != v1alpha1.DeletesMark || spec.Mode != v1alpha1.ModeBatch || spec.IntervalSeconds != 900 || spec.State != v1alpha1.StateRunning {
		t.Errorf("defaults: deletes %q, mode %q, interval %ds, state %q; want Mark, Batch, 15 minutes and Running", spec.Deletes, spec.Mode, spec.IntervalSeconds, spec.State)
	}
}

// The API server accepts exactly the names, account identifiers and object
// names internal/snowflake does, which the console checks first.
func TestSnowflakeDestinationNamesMatchInternalSnowflake(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	for _, name := range []string{"app", "app-db", "a1", strings.Repeat("a", 40), strings.Repeat("a", 41), "1app", "app-", "changeport", "app.db"} {
		t.Run("name "+name, func(t *testing.T) {
			err := c.Create(t.Context(), validDestination(namespace, name))
			wantValid := snowflake.ValidateName(name) == nil
			if wantValid && err != nil {
				t.Errorf("Create(%q) = %v, but internal/snowflake accepts the name", name, err)
			}
			if !wantValid && !apierrors.IsInvalid(err) {
				t.Errorf("Create(%q) = %v, but internal/snowflake refuses the name", name, err)
			}
		})
	}
	for i, account := range []string{"ACME-PROD", "ACME-PROD_EU", "acme-prod", "ACME.PROD", "XY12345", "ACME-PROD-EU", "ACME-"} {
		t.Run("account "+account, func(t *testing.T) {
			destination := validDestination(namespace, fmt.Sprintf("account-%d", i))
			destination.Spec.Account = account
			err := c.Create(t.Context(), destination)
			// The console normalizes what the customer enters first.
			normalized, normalizeErr := snowflake.NormalizeAccount(account)
			wantValid := normalizeErr == nil && normalized == account
			if wantValid && err != nil {
				t.Errorf("Create() with %q = %v, but internal/snowflake accepts it", account, err)
			}
			if !wantValid && !apierrors.IsInvalid(err) {
				t.Errorf("Create() with %q = %v, but internal/snowflake refuses it", account, err)
			}
		})
	}
	for i, object := range []string{"ANALYTICS", "_RAW", "RAW$2", "analytics", "MY-DB", "2DB", "MY DB", strings.Repeat("A", 256)} {
		t.Run("object "+object[:min(len(object), 20)], func(t *testing.T) {
			destination := validDestination(namespace, fmt.Sprintf("object-%d", i))
			destination.Spec.Database, destination.Spec.Schema, destination.Spec.Warehouse = object, object, object
			err := c.Create(t.Context(), destination)
			name, objectErr := snowflake.ObjectName(object)
			wantValid := objectErr == nil && name == object
			if wantValid && err != nil {
				t.Errorf("Create() with %q = %v, but internal/snowflake accepts it", object, err)
			}
			if !wantValid && !apierrors.IsInvalid(err) {
				t.Errorf("Create() with %q = %v, but internal/snowflake refuses it", object, err)
			}
		})
	}
}

func TestSnowflakeDestinationValidation(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	tooMany := make([]v1alpha1.PostgresTable, cdc.MaxTables+1)
	for i := range tooMany {
		tooMany[i] = v1alpha1.PostgresTable{Schema: "public", Name: fmt.Sprintf("t%d", i)}
	}
	tests := []struct {
		name   string
		change func(*v1alpha1.SnowflakeDestination)
		want   string
	}{
		{"an ID that is not one", func(d *v1alpha1.SnowflakeDestination) { d.Spec.ID = "A1B2C3" }, "spec.id"},
		{"no source", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Source = "" }, "a destination names one source"},
		{"sources of both kinds", func(d *v1alpha1.SnowflakeDestination) { d.Spec.CustomSource = "shop" }, "a destination names one source"},
		{"a Postgres source's topics", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Topics = []string{"orders"} }, "a Postgres source's destination delivers tables, not topics"},
		{"a source that is no source's name", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Source = "App" }, "spec.source"},
		{"no account", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Account = "" }, "spec.account"},
		{"no warehouse", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Warehouse = "" }, "spec.warehouse"},
		{"no tables", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Tables = nil }, "a Postgres source's destination delivers tables"},
		{"too many tables", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Tables = tooMany }, "spec.tables: Too many: 201: must have at most 200 items"},
		{"a table twice", func(d *v1alpha1.SnowflakeDestination) {
			d.Spec.Tables = append(d.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "orders"})
		}, "spec.tables[2]: Duplicate value"},
		{"deletes removed", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Deletes = "Remove" }, `spec.deletes: Unsupported value: "Remove"`},
		{"a pace that is no preset", func(d *v1alpha1.SnowflakeDestination) { d.Spec.IntervalSeconds = 120 }, "spec.intervalSeconds: Unsupported value: 120"},
		{"an unknown mode", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Mode = "Fast" }, `spec.mode: Unsupported value: "Fast"`},
		{"an unknown state", func(d *v1alpha1.SnowflakeDestination) { d.Spec.State = "Paused" }, `spec.state: Unsupported value: "Paused"`},
		{"a skip of no topic ID", func(d *v1alpha1.SnowflakeDestination) {
			d.Spec.Skips = []v1alpha1.MessagePlace{{Topic: "app.public.orders", TopicID: "orders", Partition: 0, Offset: 4}}
		}, "spec.skips[0].topicID"},
		{"a skip before the first offset", func(d *v1alpha1.SnowflakeDestination) {
			d.Spec.Skips = []v1alpha1.MessagePlace{{Topic: "app.public.orders", TopicID: strings.Repeat("ab", 16), Partition: 0, Offset: -1}}
		}, "spec.skips[0].offset"},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			destination := validDestination(namespace, fmt.Sprintf("invalid-%d", i))
			test.change(destination)
			if err := c.Create(t.Context(), destination); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), test.want) {
				t.Errorf("Create() error = %v, want it invalid with %q", err, test.want)
			}
		})
	}

	customTests := []struct {
		name   string
		change func(*v1alpha1.SnowflakeDestination)
		want   string
	}{
		{"no topics", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Topics = nil }, "a custom source's destination delivers topics"},
		{"tables", func(d *v1alpha1.SnowflakeDestination) {
			d.Spec.Tables = []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}}
		}, "a custom source's destination delivers topics, not tables"},
		{"a topic twice", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Topics = append(d.Spec.Topics, "orders") }, "spec.topics[2]: Duplicate value"},
		{"a topic of no topic's name", func(d *v1alpha1.SnowflakeDestination) { d.Spec.Topics = []string{"orders/v2"} }, "spec.topics[0]"},
		{"too many topics", func(d *v1alpha1.SnowflakeDestination) {
			d.Spec.Topics = nil
			for i := range v1alpha1.MaxCustomSourceTopics + 1 {
				d.Spec.Topics = append(d.Spec.Topics, fmt.Sprintf("t%d", i))
			}
		}, "spec.topics: Too many: 51: must have at most 50 items"},
		{"a custom source that is no source's name", func(d *v1alpha1.SnowflakeDestination) { d.Spec.CustomSource = "Shop" }, "spec.customSource"},
	}
	for i, test := range customTests {
		t.Run("custom: "+test.name, func(t *testing.T) {
			destination := validCustomDestination(namespace, fmt.Sprintf("invalid-custom-%d", i))
			test.change(destination)
			if err := c.Create(t.Context(), destination); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), test.want) {
				t.Errorf("Create() error = %v, want it invalid with %q", err, test.want)
			}
		})
	}

	t.Run("custom changes", func(t *testing.T) {
		destination := validCustomDestination(namespace, "custom-changes")
		if err := c.Create(t.Context(), destination); err != nil {
			t.Fatal(err)
		}
		// The topics and the skips may change.
		destination.Spec.Topics = append(destination.Spec.Topics, "payments")
		destination.Spec.Skips = []v1alpha1.MessagePlace{{Topic: "orders", TopicID: strings.Repeat("0f", 16), Partition: 2, Offset: 41}}
		if err := c.Update(t.Context(), destination); err != nil {
			t.Fatalf("Update() = %v, want allowed", err)
		}
		for name, change := range map[string]func(*v1alpha1.SnowflakeDestination){
			"the custom source": func(d *v1alpha1.SnowflakeDestination) { d.Spec.CustomSource = "pos" },
			"a Postgres source": func(d *v1alpha1.SnowflakeDestination) {
				d.Spec.CustomSource, d.Spec.Topics = "", nil
				d.Spec.Source, d.Spec.Tables = "app", []v1alpha1.PostgresTable{{Schema: "public", Name: "orders"}}
			},
		} {
			changed := destination.DeepCopy()
			change(changed)
			if err := c.Update(t.Context(), changed); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "the source cannot change") {
				t.Errorf("Update() to %s: error = %v, want %q", name, err, "the source cannot change")
			}
		}
	})

	t.Run("changes", func(t *testing.T) {
		destination := validDestination(namespace, "changes")
		if err := c.Create(t.Context(), destination); err != nil {
			t.Fatal(err)
		}
		// The tables, the warehouse, the mode, the pace and the state may
		// change.
		destination.Spec.Tables = append(destination.Spec.Tables, v1alpha1.PostgresTable{Schema: "billing", Name: "invoices"})
		destination.Spec.Warehouse = "LOADING"
		destination.Spec.Mode = v1alpha1.ModeStreaming
		destination.Spec.IntervalSeconds = 3600
		destination.Spec.State = v1alpha1.StateStopped
		if err := c.Update(t.Context(), destination); err != nil {
			t.Fatalf("Update() = %v, want allowed", err)
		}
		if destination.Spec.Mode != v1alpha1.ModeStreaming || destination.Spec.IntervalSeconds != 3600 {
			t.Errorf("mode %q and pace %d s, want Streaming and the pace kept", destination.Spec.Mode, destination.Spec.IntervalSeconds)
		}
		for name, change := range map[string]func(*v1alpha1.SnowflakeDestination){
			"the ID cannot change":       func(d *v1alpha1.SnowflakeDestination) { d.Spec.ID = "x9y8z7" },
			"the source cannot change":   func(d *v1alpha1.SnowflakeDestination) { d.Spec.Source = "other" },
			"the account cannot change":  func(d *v1alpha1.SnowflakeDestination) { d.Spec.Account = "ACME-STAGING" },
			"the database cannot change": func(d *v1alpha1.SnowflakeDestination) { d.Spec.Database = "OTHER" },
			"the schema cannot change":   func(d *v1alpha1.SnowflakeDestination) { d.Spec.Schema = "OTHER" },
		} {
			changed := destination.DeepCopy()
			change(changed)
			if err := c.Update(t.Context(), changed); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), name) {
				t.Errorf("Update() error = %v, want %q", err, name)
			}
		}
	})
}

// The reconciler's status and key Secret are what the API server accepts:
// the fake client of the other tests checks neither the CRD's schema nor
// owner references.
func TestSnowflakeDestinationReconcilesAgainstTheAPIServer(t *testing.T) {
	requireEnv(t)
	c, err := client.New(testEnv, client.Options{Scheme: testScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	namespace := sourcesNamespace(t, c)
	source := validSource(namespace, "app")
	if err := c.Create(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	destination := validDestination(namespace, "app-snowflake")
	destination.Spec.Tables = append(destination.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "invoices"})
	if err := c.Create(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	warehouses := &fakeWarehouses{failing: snowflake.Schema}
	r := &SnowflakeDestinationReconciler{Client: c, Warehouses: warehouses, ResyncInterval: time.Minute}
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(destination)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(destination), destination); err != nil {
		t.Fatal(err)
	}
	status := destination.Status
	if status.PublicKey == "" || status.Checks == nil || len(status.Checks.Results) != 8 || len(status.Tables) != 3 ||
		status.Tables[2].State != v1alpha1.TableRefused || status.Phase != v1alpha1.PhasePending {
		t.Errorf("status %+v", status)
	}
	var secret corev1.Secret
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: v1alpha1.SnowflakeKeySecretPrefix + destination.Name}, &secret); err != nil {
		t.Fatal(err)
	}
	if owner := metav1.GetControllerOf(&secret); owner == nil || owner.UID != destination.UID || owner.BlockOwnerDeletion == nil || !*owner.BlockOwnerDeletion {
		t.Errorf("key Secret owned by %+v", owner)
	}
}
