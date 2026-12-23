package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/clusters"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/customsource"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/topics"
)

// createCustomSource creates a custom source (docs/custom-sources.md) once
// its topics meet the rules, as the custom source controller checks them.
func (s *Server) createCustomSource(ctx context.Context, caller *customerContext, body api.NewCustomSource) (api.CreateSourceResponseObject, error) {
	if p, err := s.freeSourceName(ctx, caller, body.Name); err != nil {
		return nil, err
	} else if p != nil {
		return createSourceAnswer(*p)
	}
	if p, err := s.customTopicsProblem(ctx, caller, body.Topics, nil); err != nil {
		return nil, err
	} else if p != nil {
		return createSourceAnswer(*p)
	}
	source := &v1alpha1.CustomSource{
		ObjectMeta: metav1.ObjectMeta{Name: body.Name},
		Spec:       v1alpha1.CustomSourceSpec{ID: cdc.NewID(), Topics: body.Topics},
	}
	if err := s.customSources.Create(ctx, caller.id(), source); errors.Is(err, ErrSourceExists) {
		return createSourceAnswer(invalidSource("name", fmt.Sprintf("A source named %s exists.", body.Name)))
	} else if err != nil {
		return nil, err
	}
	// A Postgres source of the name may have been made meanwhile: the name
	// is one kind's, so this one goes again.
	if postgres, err := s.sources.Get(ctx, caller.id(), source.Name); err != nil {
		return nil, err
	} else if postgres != nil {
		if err := s.customSources.Delete(ctx, source); err != nil {
			return nil, err
		}
		return createSourceAnswer(invalidSource("name", fmt.Sprintf("A source named %s exists.", body.Name)))
	}
	s.audit(ctx, caller.principal, caller.id(), "source created", "source", source.Name, "kind", api.SourceKindCustom, "topics", source.Spec.Topics)
	return api.CreateSource201JSONResponse(customSourceOf(toAPICustomSource(source, nil, ptr.To(false)))), nil
}

// changeCustomSource changes a custom source's topics, once those it adds
// meet the rules.
func (s *Server) changeCustomSource(ctx context.Context, caller *customerContext, source *v1alpha1.CustomSource, body api.SourceChange) (api.ChangeSourceResponseObject, error) {
	switch {
	case source.DeletionTimestamp != nil:
		return api.ChangeSource409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(sourceDeleting)}, nil
	case body.Tables != nil || body.RetentionMs != nil || body.State != nil:
		return changeSourceAnswer(invalidSource("topics", "A custom source has topics, not tables, retention or a state."))
	case body.Topics == nil:
		return changeSourceAnswer(invalidSource("topics", "Choose the source's topics."))
	}
	if p, err := s.customTopicsProblem(ctx, caller, *body.Topics, source.Spec.Topics); err != nil {
		return nil, err
	} else if p != nil {
		return changeSourceAnswer(*p)
	}
	source.Spec.Topics = *body.Topics
	histories, err := s.topicSchemas(ctx, caller.id(), []v1alpha1.CustomSource{*source})
	if err != nil {
		return nil, err
	}
	if err := s.customSources.Update(ctx, source); errors.Is(err, ErrSourceChanged) {
		return changeSourceAnswer(problem(http.StatusConflict, "The source changed meanwhile", "Look at it again, and change it then."))
	} else if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "source changed", "source", source.Name, "kind", api.SourceKindCustom, "topics", source.Spec.Topics)
	return api.ChangeSource200JSONResponse(customSourceOf(s.customSourceView(ctx, caller, source, histories))), nil
}

// customTopicsProblem checks the topics of a custom source, which writes
// current now: from 1 to 50 named topics, each once, and those it adds must
// meet the rules, as the custom source controller checks them before they
// join. The schemas are checked once the customer has a source, whose
// registry holds them.
func (s *Server) customTopicsProblem(ctx context.Context, caller *customerContext, names, current []string) (*api.Problem, error) {
	invalid := func(detail string) (*api.Problem, error) {
		p := invalidSource("topics", detail)
		return &p, nil
	}
	if len(names) == 0 || len(names) > v1alpha1.MaxCustomSourceTopics {
		return invalid(fmt.Sprintf("Choose from 1 to %d topics.", v1alpha1.MaxCustomSourceTopics))
	}
	var added []string
	for i, name := range names {
		var field *topics.FieldError
		if err := topics.ValidateName(name); errors.As(err, &field) {
			return invalid(fmt.Sprintf("Topic %s: %s.", name, field.Message))
		}
		if slices.Contains(names[:i], name) {
			return invalid(fmt.Sprintf("Topic %s is chosen twice.", name))
		}
		if !slices.Contains(current, name) {
			added = append(added, name)
		}
	}
	if len(added) == 0 {
		return nil, nil
	}
	postgres, err := s.sources.List(ctx, caller.id())
	if err != nil {
		return nil, err
	}
	custom, err := s.customSources.List(ctx, caller.id())
	if err != nil {
		return nil, err
	}
	prefixes := make([]string, len(postgres))
	for i, source := range postgres {
		prefixes[i] = source.Name
	}
	var registry customsource.Registry
	if len(postgres) > 0 || len(custom) > 0 {
		registry = s.subjects
	}
	_, refusals, err := customsource.Check(ctx, consoleTopics{clusters: s.clusters, customerID: caller.id()}, registry, namespaceOf(caller.id()), prefixes, added)
	var down *customsource.UnreachableError
	switch {
	case errors.Is(err, clusters.ErrNotReady):
		return &notReadyYet, nil
	case errors.As(err, &down):
		s.logger.Warn("could not check a custom source's topics", "tenant", caller.id(), "error", err.Error())
		p := problem(http.StatusConflict, "Changeport can't check the topics right now", fmt.Sprintf("It can't %s. Try again in a minute.", down.What))
		return &p, nil
	case err != nil:
		return nil, err
	case len(refusals) > 0:
		return invalid(strings.Join(refusals, " "))
	}
	return nil, nil
}

// consoleTopics reads a customer's topics for the rules of custom sources'
// topics, through the console's Kafka user.
type consoleTopics struct {
	clusters   Clusters
	customerID string
}

// Describe implements customsource.Topics. The rules read whether a topic
// exists and is compacted; its ends are the controller's to note.
func (c consoleTopics) Describe(ctx context.Context, _ string, names []string) (map[string]customsource.TopicState, error) {
	settings, err := c.clusters.Topics(ctx, c.customerID)
	if err != nil {
		return nil, err
	}
	states := map[string]customsource.TopicState{}
	for _, topic := range settings {
		if slices.Contains(names, topic.Name) {
			states[topic.Name] = customsource.TopicState{Compacted: strings.Contains(topic.CleanupPolicy, "compact")}
		}
	}
	return states, nil
}

// existingCustomSource returns the request's custom source, or the problem
// why there is none to act on.
func (s *Server) existingCustomSource(ctx context.Context, caller *customerContext, name string) (*v1alpha1.CustomSource, *api.Problem, error) {
	source, err := s.customSources.Get(ctx, caller.id(), name)
	if err != nil {
		return nil, nil, err
	}
	if source == nil {
		p := problem(http.StatusNotFound, "No such source", fmt.Sprintf("There is no custom source %s.", name))
		return nil, &p, nil
	}
	return source, nil, nil
}

// GetSourceClientProperties implements api.StrictServerInterface: a custom
// source's user's credentials, whole, once its password is made and while
// no new one is asked for, so that nobody downloads a password about to
// stop.
func (s *Server) GetSourceClientProperties(ctx context.Context, request api.GetSourceClientPropertiesRequestObject) (api.GetSourceClientPropertiesResponseObject, error) {
	caller, refused, err := s.sourceCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.GetSourceClientProperties403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetSourceClientProperties404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	source, p, err := s.existingCustomSource(ctx, caller, request.Source)
	conflict := func(p api.Problem) (api.GetSourceClientPropertiesResponseObject, error) {
		return api.GetSourceClientProperties409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
	}
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.GetSourceClientProperties404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	case source.DeletionTimestamp != nil:
		return conflict(sourceDeleting)
	case caller.customer.Status.BootstrapAddress == "":
		return conflict(notReadyYet)
	case credentialsPending(source) != "":
		return conflict(problem(http.StatusConflict, "The credentials are not ready", credentialsPending(source)))
	}
	user := provisioning.CustomSourceUser(source.Name)
	jaas, err := s.clusters.UserCredentials(ctx, caller.id(), user)
	if errors.Is(err, clusters.ErrNotReady) {
		return conflict(problem(http.StatusConflict, "The credentials are not ready", userNotMadeYet))
	}
	if err != nil {
		return nil, err
	}
	ca, err := s.clusters.ListenerCA(ctx, caller.id())
	if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "credentials downloaded", "source", source.Name, "kind", api.SourceKindCustom)
	return clientPropertiesDownload(provisioning.ClientPropertiesFile(caller.id(), user, caller.customer.Status.BootstrapAddress, jaas, ca)), nil
}

// RotateSourcePassword implements api.StrictServerInterface: the custom
// source controller deletes the user's password, which stops it at once,
// and Strimzi makes a new one.
func (s *Server) RotateSourcePassword(ctx context.Context, request api.RotateSourcePasswordRequestObject) (api.RotateSourcePasswordResponseObject, error) {
	caller, refused, err := s.sourceCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.RotateSourcePassword403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.RotateSourcePassword404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	source, p, err := s.existingCustomSource(ctx, caller, request.Source)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.RotateSourcePassword404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	case source.DeletionTimestamp != nil:
		return api.RotateSourcePassword409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(sourceDeleting)}, nil
	}
	if err := s.customSources.RotatePassword(ctx, source, time.Now()); err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "source password rotated", "source", source.Name, "kind", api.SourceKindCustom)
	return api.RotateSourcePassword200JSONResponse(customSourceOf(toAPICustomSource(source, nil, ptr.To(false)))), nil
}

const userNotMadeYet = "Its user's password is not made yet. Try again in a minute."

// credentialsPending says why a custom source's credentials are not to be
// downloaded yet, or is empty: a new password is being made, or the
// controller has not seen its user's password made, which the page then
// still says it waits for.
func credentialsPending(source *v1alpha1.CustomSource) string {
	if rotatingPassword(source) {
		return "A new password is being made, and the old one no longer works. Try again in a minute."
	}
	if ready := meta.FindStatusCondition(source.Status.Conditions, v1alpha1.ConditionReady); ready == nil || ready.Reason == v1alpha1.CustomSourceReasonWaitingForUser {
		return userNotMadeYet
	}
	return ""
}

// rotatingPassword reports whether a new password was asked for a custom
// source's user and is not made yet: the old one stops, if it has not.
func rotatingPassword(source *v1alpha1.CustomSource) bool {
	asked := source.Annotations[v1alpha1.RotatePasswordAnnotation]
	if _, err := time.Parse(time.RFC3339, asked); err != nil {
		// The controller acts on no other value.
		return false
	}
	return asked != source.Status.PasswordRotation || source.Status.PasswordRotatedAt == nil
}

// customSourceView describes a custom source for the API, with whether its
// credentials are ready to download, whether it writes and what changed in
// its topics' schemas, by histories. It can't fail, so that a request that
// saved a change never answers with an error.
func (s *Server) customSourceView(ctx context.Context, caller *customerContext, source *v1alpha1.CustomSource, histories map[string]v1alpha1.TopicSchemas) api.CustomSource {
	user := provisioning.CustomSourceUser(source.Name)
	ready := source.DeletionTimestamp == nil && credentialsPending(source) == ""
	if ready {
		_, err := s.clusters.UserCredentials(ctx, caller.id(), user)
		if err != nil && !errors.Is(err, clusters.ErrNotReady) {
			s.logger.Warn("could not read a custom source's credentials", "tenant", caller.id(), "source", source.Name, "error", err.Error())
		}
		ready = err == nil
	}
	out := toAPICustomSource(source, histories, &ready)
	if a, ok := s.customSourcesActivity(ctx, caller.id(), []v1alpha1.CustomSource{*source}, user, time.Now())[source.Name]; ok {
		out.Activity = &a
	}
	return out
}

// toAPICustomSource describes a custom source for the API, with its topics'
// histories by topic, nil when not read; credentialsReady is left out when
// unknown.
func toAPICustomSource(source *v1alpha1.CustomSource, histories map[string]v1alpha1.TopicSchemas, credentialsReady *bool) api.CustomSource {
	out := api.CustomSource{
		Kind: api.CustomSourceKindCustom, Name: source.Name, Id: source.Spec.ID, User: provisioning.CustomSourceUser(source.Name),
		Phase: cmp.Or(source.Status.Phase, v1alpha1.CustomSourcePending), Reason: v1alpha1.CustomSourcePending,
		Message: "Waiting for the custom source controller.", CreatedAt: source.CreationTimestamp.UTC(),
		CredentialsReady: credentialsReady, Topics: make([]api.CustomSourceTopic, 0, len(source.Spec.Topics)),
	}
	if ready := meta.FindStatusCondition(source.Status.Conditions, v1alpha1.ConditionReady); ready != nil {
		out.Ready = ready.Status == metav1.ConditionTrue && ready.ObservedGeneration >= source.Generation
		out.Reason, out.Message = ready.Reason, ready.Message
	}
	if source.DeletionTimestamp != nil {
		out.Deleting = ptr.To(true)
		out.Ready = false
	}
	if at := source.Status.PasswordRotatedAt; at != nil {
		out.PasswordRotatedAt = ptr.To(at.UTC())
	}
	for _, name := range source.Spec.Topics {
		topic := api.CustomSourceTopic{Name: name}
		if i := slices.IndexFunc(source.Status.Topics, func(t v1alpha1.CustomSourceTopic) bool { return t.Name == name }); i >= 0 {
			topic.Joined = true
			topic.HeldData = slices.ContainsFunc(source.Status.Topics[i].JoinedAt, func(p v1alpha1.PartitionOffset) bool { return p.Offset > 0 })
		}
		if histories != nil {
			topic.SchemaChanges = ptr.To(topicChangeNotices(histories[name]))
		}
		out.Topics = append(out.Topics, topic)
	}
	return out
}
