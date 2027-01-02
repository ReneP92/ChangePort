package console

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
)

// maxPendingAcknowledgements caps the acknowledgements an annotation holds
// before its resource's controller takes them, within seconds, so that the
// annotation stays small.
const maxPendingAcknowledgements = 200

func acknowledgeConflict(title, detail string) api.AcknowledgeSchemaChangesResponseObject {
	return api.AcknowledgeSchemaChanges409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict, title, detail))}
}

func acknowledgeNotFound(p api.Problem) api.AcknowledgeSchemaChangesResponseObject {
	return api.AcknowledgeSchemaChanges404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(p)}
}

// AcknowledgeSchemaChanges implements api.StrictServerInterface.
func (s *Server) AcknowledgeSchemaChanges(ctx context.Context, request api.AcknowledgeSchemaChangesRequestObject) (api.AcknowledgeSchemaChangesResponseObject, error) {
	caller, refused, err := s.sourceCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.AcknowledgeSchemaChanges403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return acknowledgeNotFound(*refused), nil
	}
	invalid := func(title, detail string) (api.AcknowledgeSchemaChangesResponseObject, error) {
		return api.AcknowledgeSchemaChanges400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(problem(http.StatusBadRequest, title, detail))}, nil
	}
	body := request.Body
	if len(body.Changes) == 0 || len(body.Changes) > 10 || slices.ContainsFunc(body.Changes, func(c api.SchemaChangeRef) bool { return !c.Part.Valid() || c.Version < 1 }) {
		return invalid("Invalid changes", "Name from 1 to 10 changes, each a part, Value or Key, and a version from 1.")
	}
	table := body.Schema != nil && body.Name != nil
	switch {
	case body.Topic != nil && body.Schema == nil && body.Name == nil:
		return s.acknowledgeTopicChanges(ctx, caller, request.Source, *body.Topic, body.Changes)
	case body.Topic == nil && table:
		return s.acknowledgeTableChanges(ctx, caller, request.Source, *body.Schema, *body.Name, body.Changes)
	default:
		return invalid("Invalid request", "Name either a table, by its schema and name, or a topic.")
	}
}

// acknowledgeTableChanges acknowledges changes of a Postgres source's table.
func (s *Server) acknowledgeTableChanges(ctx context.Context, caller *customerContext, name, schema, table string, changes []api.SchemaChangeRef) (api.AcknowledgeSchemaChangesResponseObject, error) {
	for range 3 {
		source, p, err := s.existingSource(ctx, caller, name)
		switch {
		case err != nil:
			return nil, err
		case p != nil:
			return acknowledgeNotFound(*p), nil
		case source.DeletionTimestamp != nil:
			return acknowledgeConflict("The source is being deleted", "Its tables' changes no longer alert."), nil
		}
		synced := slices.ContainsFunc(source.Spec.Tables, func(t v1alpha1.PostgresTable) bool { return t.Schema == schema && t.Name == table })
		i := slices.IndexFunc(source.Status.Tables, func(t v1alpha1.TableStatus) bool { return t.Schema == schema && t.Name == table })
		if !synced || i < 0 {
			return acknowledgeNotFound(problem(http.StatusNotFound, "No such table", fmt.Sprintf("Source %s does not sync table %s.%s.", source.Name, schema, table))), nil
		}
		pending, err := v1alpha1.SchemaAcknowledgements(source)
		if err != nil {
			return nil, err
		}
		acknowledged := func() (api.AcknowledgeSchemaChangesResponseObject, error) {
			view := toAPISource(source)
			s.addNumbersLeftOut(ctx, caller.id(), &view)
			return api.AcknowledgeSchemaChanges200JSONResponse(sourceOf(view)), nil
		}
		status := source.Status.Tables[i]
		acknowledgements := newAcknowledgements(status.SchemaHistory, acknowledgementsOf(status, pending), changes, caller.principal.UserID)
		if len(acknowledgements) == 0 {
			return acknowledged()
		}
		for j := range acknowledgements {
			acknowledgements[j].Schema, acknowledgements[j].Name = schema, table
		}
		if len(pending)+len(acknowledgements) > maxPendingAcknowledgements {
			return stillTakingAcknowledgements, nil
		}
		if err := s.sources.AcknowledgeSchemaChanges(ctx, source, acknowledgements); errors.Is(err, ErrSourceChanged) {
			continue
		} else if err != nil {
			return nil, err
		}
		s.audit(ctx, caller.principal, caller.id(), "source schema changes acknowledged",
			"source", source.Name, "table", schema+"."+table, "changes", versionsOf(acknowledgements))
		for _, a := range acknowledgements {
			source.Status.Tables[i].Acknowledge(a)
		}
		return acknowledged()
	}
	return acknowledgeConflict("The source changed meanwhile", "Look at its tables again, and acknowledge them then."), nil
}

// acknowledgeTopicChanges acknowledges changes of a topic a custom source
// writes, for every source that writes it.
func (s *Server) acknowledgeTopicChanges(ctx context.Context, caller *customerContext, name, topic string, changes []api.SchemaChangeRef) (api.AcknowledgeSchemaChangesResponseObject, error) {
	source, p, err := s.existingCustomSource(ctx, caller, name)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return acknowledgeNotFound(*p), nil
	case source.DeletionTimestamp != nil:
		return acknowledgeConflict("The source is being deleted", "If another source writes the topic, acknowledge its changes there."), nil
	case !slices.Contains(source.Spec.Topics, topic):
		return acknowledgeNotFound(problem(http.StatusNotFound, "No such topic", fmt.Sprintf("Source %s does not write topic %s.", source.Name, topic))), nil
	}
	for range 3 {
		histories, err := s.topicSchemas(ctx, caller.id(), []v1alpha1.CustomSource{*source})
		if err != nil {
			return nil, err
		}
		schemas := histories[topic]
		pending, err := v1alpha1.SchemaAcknowledgements(&schemas)
		if err != nil {
			return nil, err
		}
		acknowledgements := newAcknowledgements(schemas.Status.SchemaHistory, pending, changes, caller.principal.UserID)
		if len(pending)+len(acknowledgements) > maxPendingAcknowledgements {
			return stillTakingAcknowledgements, nil
		}
		if len(acknowledgements) > 0 {
			if err := s.customSources.AcknowledgeSchemaChanges(ctx, &schemas, acknowledgements); errors.Is(err, ErrSourceChanged) {
				continue
			} else if err != nil {
				return nil, err
			}
			s.audit(ctx, caller.principal, caller.id(), "source schema changes acknowledged",
				"source", source.Name, "kind", api.SourceKindCustom, "topic", topic, "changes", versionsOf(acknowledgements))
			for _, a := range acknowledgements {
				schemas.Status.Acknowledge(a)
			}
			histories[topic] = schemas
		}
		return api.AcknowledgeSchemaChanges200JSONResponse(customSourceOf(s.customSourceView(ctx, caller, source, histories))), nil
	}
	return acknowledgeConflict("The topic changed meanwhile", "Look at its changes again, and acknowledge them then."), nil
}

var stillTakingAcknowledgements = acknowledgeConflict("Changeport is still taking earlier acknowledgements", "Try again in a minute.")

// newAcknowledgements are an admin's acknowledgements of changes, those the
// history keeps and nobody acknowledged, nor has an acknowledgement pending
// for, as the resource's controller will take them.
func newAcknowledgements(history v1alpha1.SchemaHistory, pending []v1alpha1.SchemaChangeAcknowledgement, changes []api.SchemaChangeRef, by string) []v1alpha1.SchemaChangeAcknowledgement {
	taken := acknowledged(history, pending)
	var acknowledgements []v1alpha1.SchemaChangeAcknowledgement
	now := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	for _, c := range changes {
		a := v1alpha1.SchemaChangeAcknowledgement{Part: string(c.Part), Version: c.Version, By: by, At: now}
		if taken.Acknowledge(a) {
			acknowledgements = append(acknowledgements, a)
		}
	}
	return acknowledgements
}

// acknowledged is a history once its controller takes the pending
// acknowledgements.
func acknowledged(history v1alpha1.SchemaHistory, pending []v1alpha1.SchemaChangeAcknowledgement) *v1alpha1.SchemaHistory {
	taken := history.DeepCopy()
	for _, a := range pending {
		taken.Acknowledge(a)
	}
	return taken
}

// acknowledgementsOf are the acknowledgements among a source's that are of
// a table.
func acknowledgementsOf(table v1alpha1.TableStatus, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) []v1alpha1.SchemaChangeAcknowledgement {
	return slices.DeleteFunc(slices.Clone(acknowledgements), func(a v1alpha1.SchemaChangeAcknowledgement) bool {
		return a.Schema != table.Schema || a.Name != table.Name
	})
}

// versionsOf names acknowledged changes for the audit log, as "Value 2".
func versionsOf(acknowledgements []v1alpha1.SchemaChangeAcknowledgement) []string {
	versions := make([]string, len(acknowledgements))
	for i, a := range acknowledgements {
		versions[i] = fmt.Sprintf("%s %d", a.Part, a.Version)
	}
	return versions
}

// schemaChangeNotices are a history's changes that no admin acknowledged,
// nor has an acknowledgement pending for.
func schemaChangeNotices(history v1alpha1.SchemaHistory, pending []v1alpha1.SchemaChangeAcknowledgement) []api.SchemaChangeNotice {
	notices := []api.SchemaChangeNotice{}
	for _, change := range acknowledged(history, pending).SchemaChanges {
		if change.AcknowledgedBy == "" {
			notices = append(notices, api.SchemaChangeNotice{
				Part: api.SchemaChangeNoticePart(change.Part), Version: change.Version,
				Severity: api.SchemaChangeNoticeSeverity(change.Severity), Message: change.Message, At: change.At.UTC(),
			})
		}
	}
	return notices
}

// topicChangeNotices are the notices of a topic custom sources write.
func topicChangeNotices(schemas v1alpha1.TopicSchemas) []api.SchemaChangeNotice {
	// An unreadable annotation, which only a hand-written one gives, the
	// topic's controller drops.
	pending, _ := v1alpha1.SchemaAcknowledgements(&schemas)
	return schemaChangeNotices(schemas.Status.SchemaHistory, pending)
}

// topicSchemas are the histories of the topics of a customer's custom
// sources, by topic; it reads none for no sources.
func (s *Server) topicSchemas(ctx context.Context, customerID string, sources []v1alpha1.CustomSource) (map[string]v1alpha1.TopicSchemas, error) {
	histories := map[string]v1alpha1.TopicSchemas{}
	if len(sources) == 0 {
		return histories, nil
	}
	list, err := s.customSources.TopicSchemas(ctx, customerID)
	if err != nil {
		return nil, err
	}
	for _, schemas := range list {
		histories[schemas.Spec.Topic] = schemas
	}
	return histories, nil
}
