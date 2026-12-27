package controller

import (
	"slices"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// streamingSeries are the streaming series of the test's destination: the
// tables that should follow their source, each with its topic, and the
// destination's source, if it streams.
func streamingSeries(t *testing.T) (tables, sources []string) {
	t.Helper()
	registry := prometheus.NewRegistry()
	registry.MustRegister(streaming)
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["tenant"] != strings.TrimPrefix(sourcesNamespaceName, provisioning.NamespacePrefix) || labels["destination"] != destinationName {
				continue
			}
			if metric.GetGauge().GetValue() != 1 {
				t.Errorf("%s%v = %v, want 1", family.GetName(), labels, metric.GetGauge().GetValue())
			}
			switch family.GetName() {
			case "changeport_destination_table_streaming":
				tables = append(tables, labels["table"]+" "+labels["topic"])
			case "changeport_destination_streaming":
				sources = append(sources, labels["source"])
			}
		}
	}
	return tables, sources
}

// The provisioner says which tables should follow their source within
// moments, as the sink's own series go when it does.
func TestDestinationSaysWhichTablesStream(t *testing.T) {
	states := []struct {
		table, state string
		resync       *v1alpha1.TableResync
		uncopied     bool
	}{
		{table: "merging", state: v1alpha1.TableMerging},
		{table: "pending", state: v1alpha1.TablePending},
		{table: "resynced", state: v1alpha1.TableMerging, resync: &v1alpha1.TableResync{State: v1alpha1.ResyncDone}},
		{table: "resync_failed", state: v1alpha1.TableMerging, resync: &v1alpha1.TableResync{State: v1alpha1.ResyncFailed}},
		{table: "loading", state: v1alpha1.TableLoading},
		{table: "copying", state: v1alpha1.TableMerging, uncopied: true},
		{table: "stopped", state: v1alpha1.TableStopped},
		{table: "resyncing", state: v1alpha1.TableMerging, resync: &v1alpha1.TableResync{State: v1alpha1.ResyncCopying}},
	}
	destination, source := newDestination(), destinationSource()
	destination.Spec.Mode = v1alpha1.ModeStreaming
	destination.Spec.Tables, source.Spec.Tables = nil, nil
	for _, s := range states {
		table := v1alpha1.PostgresTable{Schema: "public", Name: s.table}
		destination.Spec.Tables = append(destination.Spec.Tables, table)
		source.Spec.Tables = append(source.Spec.Tables, table)
		source.Status.Tables = append(source.Status.Tables, v1alpha1.TableStatus{Schema: "public", Name: s.table, Copied: !s.uncopied})
	}
	// The source does not sync it, so it is refused.
	destination.Spec.Tables = append(destination.Spec.Tables, v1alpha1.PostgresTable{Schema: "public", Name: "refused"})
	d := newDestinationTest(t, destination, source)
	d.reconcile(destinationName)
	destination = d.get(destinationName)
	for i, s := range states {
		destination.Status.Tables[i].State, destination.Status.Tables[i].Resync = s.state, s.resync
	}
	if err := d.client.Status().Update(t.Context(), destination); err != nil {
		t.Fatal(err)
	}
	d.reconcile(destinationName)
	tables, sources := streamingSeries(t)
	topic := func(table string) string { return "public." + table + " " + source.Name + ".public." + table }
	want := []string{topic("merging"), topic("pending"), topic("resync_failed"), topic("resynced")}
	slices.Sort(tables)
	if !slices.Equal(tables, want) || !slices.Equal(sources, []string{source.Name}) {
		t.Errorf("the tables %q of %q stream, want %q of %s", tables, sources, want, source.Name)
	}

	none := func(when string) {
		t.Helper()
		if tables, sources := streamingSeries(t); len(tables)+len(sources) != 0 {
			t.Errorf("%s, the tables %q of %q stream, want none", when, tables, sources)
		}
	}
	change := func(change func(*v1alpha1.SnowflakeDestinationSpec)) {
		t.Helper()
		destination := d.get(destinationName)
		change(&destination.Spec)
		d.update(destination)
		d.reconcile(destinationName)
		d.reconcile(destinationName)
	}
	change(func(spec *v1alpha1.SnowflakeDestinationSpec) { spec.State = v1alpha1.StateStopped })
	none("paused")
	change(func(spec *v1alpha1.SnowflakeDestinationSpec) { spec.State = v1alpha1.StateRunning })
	if tables, _ := streamingSeries(t); len(tables) != len(want) {
		t.Errorf("resumed, the tables %q stream, want %q", tables, want)
	}
	change(func(spec *v1alpha1.SnowflakeDestinationSpec) { spec.Mode = v1alpha1.ModeBatch })
	none("in batch")
	change(func(spec *v1alpha1.SnowflakeDestinationSpec) { spec.Mode = v1alpha1.ModeStreaming })
	if err := d.client.Delete(t.Context(), d.get(destinationName)); err != nil {
		t.Fatal(err)
	}
	d.reconcile(destinationName)
	none("deleted")
}
