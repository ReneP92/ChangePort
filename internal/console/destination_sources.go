package console

import (
	"context"
	"fmt"
	"slices"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/console/api"
)

// destinationSource is a destination's source of either kind, as the
// console checks what a destination of it delivers: a Postgres source's
// tables, or a custom source's topics, each a table of no schema.
type destinationSource struct {
	name     string
	custom   bool
	deleting bool
	// tables are what the source syncs or writes, in its order.
	tables []cdc.Table
	// joined are the custom source's topics that joined it, which it
	// writes (docs/custom-sources.md, Joining).
	joined []string
	// postgres is the Postgres source, for its resyncs' copies.
	postgres *v1alpha1.PostgresSource
}

func postgresDestinationSource(source *v1alpha1.PostgresSource) *destinationSource {
	return &destinationSource{name: source.Name, deleting: source.DeletionTimestamp != nil, tables: specTables(source), postgres: source}
}

func customDestinationSource(source *v1alpha1.CustomSource) *destinationSource {
	out := &destinationSource{name: source.Name, custom: true, deleting: source.DeletionTimestamp != nil}
	for _, topic := range source.Spec.Topics {
		out.tables = append(out.tables, cdc.Table{Name: topic})
	}
	for _, topic := range source.Status.Topics {
		out.joined = append(out.joined, topic.Name)
	}
	return out
}

// kind is the source's kind, as the API names it.
func (d *destinationSource) kind() api.SourceKind {
	if d.custom {
		return api.SourceKindCustom
	}
	return api.SourceKindPostgres
}

// has reports whether the source syncs the table, or lists the topic.
func (d *destinationSource) has(table cdc.Table) bool { return slices.Contains(d.tables, table) }

// writes reports whether the source delivers the table to its topic now: a
// Postgres source each table it syncs, a custom source each topic that
// joined it.
func (d *destinationSource) writes(table cdc.Table) bool {
	return d.has(table) && (!d.custom || slices.Contains(d.joined, table.Name))
}

// missing says why the source does not deliver the table, which it lacks or
// has yet to join it, or nothing if it does.
func (d *destinationSource) missing(table cdc.Table) string {
	switch {
	case d.custom && !d.has(table):
		return fmt.Sprintf("The source %s does not write topic %s; add it to the source first.", d.name, table.Name)
	case d.custom && !d.writes(table):
		return fmt.Sprintf("Topic %s has not joined the source %s yet; the source's page says why.", table.Name, d.name)
	case !d.has(table):
		return fmt.Sprintf("The source %s does not sync the table %s; add it to the source first.", d.name, table)
	}
	return ""
}

// destinationSourceNamed returns the customer's source of the name, of
// either kind, as names are one kind's; or nil.
func (s *Server) destinationSourceNamed(ctx context.Context, customerID, name string) (*destinationSource, error) {
	postgres, err := s.sources.Get(ctx, customerID, name)
	if err != nil || postgres != nil {
		if postgres == nil {
			return nil, err
		}
		return postgresDestinationSource(postgres), nil
	}
	if s.customSources == nil {
		return nil, nil
	}
	custom, err := s.customSources.Get(ctx, customerID, name)
	if err != nil || custom == nil {
		return nil, err
	}
	return customDestinationSource(custom), nil
}

// sourceOf returns a destination's source, or nil if it is gone.
func (s *Server) sourceOf(ctx context.Context, customerID string, destination *v1alpha1.SnowflakeDestination) (*destinationSource, error) {
	if !destination.Custom() {
		source, err := s.sources.Get(ctx, customerID, destination.Spec.Source)
		if err != nil || source == nil {
			return nil, err
		}
		return postgresDestinationSource(source), nil
	}
	if s.customSources == nil {
		return nil, nil
	}
	source, err := s.customSources.Get(ctx, customerID, destination.Spec.CustomSource)
	if err != nil || source == nil {
		return nil, err
	}
	return customDestinationSource(source), nil
}

// deliveredTables are a destination's tables, or its topics, each a table
// of no schema.
func deliveredTables(destination *v1alpha1.SnowflakeDestination) []cdc.Table {
	return cdcTables(destination.SourceTables())
}

// statusOf is a destination's status of a table, if the status has it.
func statusOf(destination *v1alpha1.SnowflakeDestination, table cdc.Table) (v1alpha1.DestinationTableStatus, bool) {
	i := slices.IndexFunc(destination.Status.Tables, func(t v1alpha1.DestinationTableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name })
	if i < 0 {
		return v1alpha1.DestinationTableStatus{}, false
	}
	return destination.Status.Tables[i], true
}
