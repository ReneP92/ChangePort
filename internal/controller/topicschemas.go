package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc/schemachange"
	"github.com/ReneP92/changeport/internal/events"
)

// TopicSchemasReconciler follows the schemas of the topics custom sources
// write (docs/custom-sources.md, Schema-change warnings), one TopicSchemas
// per topic, which the custom source controller makes as the topic joins:
//   - every Interval, it classifies each new version of the topic's
//     schemas, as the Postgres source controller does its tables', keeps
//     those that can hurt consumers in the status, and records each on the
//     timeline;
//   - it moves the admins' acknowledgements from the annotation the console
//     writes into the status, and counts the changes nobody acknowledged,
//     which alert;
//   - it deletes the TopicSchemas once no source writes the topic.
type TopicSchemasReconciler struct {
	Client   client.Client
	Registry SchemaRegistry
	// Events records schema changes on the timeline; nil records none.
	Events EventRecorder
	// Interval is how often a topic's schemas are read.
	Interval time.Duration
	// SchemaTimeout bounds a look at a topic's schemas; 30 seconds by
	// default.
	SchemaTimeout time.Duration
	// Now is the time; time.Now by default.
	Now func() time.Time

	looks looks
}

// SetupWithManager registers the reconciler with mgr.
func (r *TopicSchemasReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.TopicSchemas{}).
		// A source that goes, or changes its topics, may have been the last
		// to write one.
		Watches(&v1alpha1.CustomSource{}, handler.EnqueueRequestsFromMapFunc(r.schemasBeside), builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Named("topicschemas").
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

// schemasBeside are the TopicSchemas in a custom source's namespace.
func (r *TopicSchemasReconciler) schemasBeside(ctx context.Context, source client.Object) []ctrl.Request {
	var list v1alpha1.TopicSchemasList
	if err := r.Client.List(ctx, &list, client.InNamespace(source.GetNamespace())); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list the topics' schemas beside a custom source", "source", source.GetName())
		return nil
	}
	requests := make([]ctrl.Request, len(list.Items))
	for i := range list.Items {
		requests[i] = ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])}
	}
	return requests
}

// Reconcile implements reconcile.Reconciler.
func (r *TopicSchemasReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return result, err
}

func (r *TopicSchemasReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var schemas v1alpha1.TopicSchemas
	if err := r.Client.Get(ctx, req.NamespacedName, &schemas); apierrors.IsNotFound(err) {
		return ctrl.Result{}, r.forgetGone(ctx, req.Namespace)
	} else if err != nil {
		return ctrl.Result{}, err
	}
	writers, err := customSourcesWriting(ctx, r.Client, schemas.Namespace, schemas.Spec.Topic)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !schemas.DeletionTimestamp.IsZero() || len(writers) == 0 {
		recordTopicSchemaChanges(&schemas, nil)
		if err := r.Client.Delete(ctx, &schemas, client.Preconditions{UID: &schemas.UID}); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete the schema history of topic %s: %w", schemas.Spec.Topic, err)
		}
		return ctrl.Result{}, nil
	}

	status := schemas.Status.DeepCopy()
	due := r.looks.due(schemas.UID, r.now(), r.Interval)
	var found []events.Event
	if due {
		found = r.check(ctx, &schemas, &status.SchemaHistory)
	}
	acknowledged := takeAcknowledgements(ctx, &schemas, func(a v1alpha1.SchemaChangeAcknowledgement) { status.Acknowledge(a) })
	if !equality.Semantic.DeepEqual(schemas.Status, *status) {
		schemas.Status = *status
		if err := r.Client.Status().Update(ctx, &schemas); err != nil {
			return ctrl.Result{}, fmt.Errorf("update the schema history of topic %s: %w", schemas.Spec.Topic, err)
		}
	}
	// Only once the status holds their versions, as for a Postgres source.
	if due {
		r.looks.done(schemas.UID, r.now(), r.Interval)
	}
	recordTopicSchemaChanges(&schemas, status.SchemaChanges)
	if r.Events != nil && len(found) > 0 {
		r.Events.Record(found...)
	}
	if acknowledged {
		if err := forgetAcknowledgements(ctx, r.Client, &schemas); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: r.Interval}, nil
}

// check classifies the new versions of the topic's schemas into history,
// and returns the timeline's event of each, to record once the status that
// holds its version is written.
func (r *TopicSchemasReconciler) check(ctx context.Context, schemas *v1alpha1.TopicSchemas, history *v1alpha1.SchemaHistory) []events.Event {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(r.SchemaTimeout, defaultSchemaTimeout))
	defer cancel()
	topic := schemas.Spec.Topic
	reader := newSchemaReader(r.Registry, schemas.Namespace)
	versions, err := reader.check(ctx, topic, history, reader.record)
	if err != nil {
		ctrl.LoggerFrom(ctx).Info("could not read a topic's schemas", "topic", topic, "error", err.Error())
	}
	found := make([]events.Event, len(versions))
	for i, v := range versions {
		message := fmt.Sprintf("Topic %s changed: %s", topic, keep(history, v, r.now(), schemachange.Fields))
		if v.part == v1alpha1.SchemaPartKey {
			message = "The key of topic" + message[len("Topic"):]
		}
		found[i] = schemaChanged(schemas, topic, v, after(r.now(), i), message)
	}
	keepWithinBudget(history)
	return found
}

// forgetGone removes the series of the topics in a namespace that have no
// TopicSchemas anymore, as when the namespace went with its customer.
func (r *TopicSchemasReconciler) forgetGone(ctx context.Context, namespace string) error {
	var list v1alpha1.TopicSchemasList
	if err := r.Client.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("list the topics' schemas: %w", err)
	}
	topics := make([]string, len(list.Items))
	for i, schemas := range list.Items {
		topics[i] = schemas.Spec.Topic
	}
	forgetTopicSchemaChanges(namespace, topics)
	return nil
}

func (r *TopicSchemasReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// customSourcesWriting are the custom sources in a namespace that write a
// topic, without those being deleted, by name.
func customSourcesWriting(ctx context.Context, c client.Client, namespace, topic string) ([]string, error) {
	var sources v1alpha1.CustomSourceList
	if err := c.List(ctx, &sources, client.InNamespace(namespace)); err != nil {
		return nil, fmt.Errorf("list the custom sources: %w", err)
	}
	var writers []string
	for _, source := range sources.Items {
		if source.DeletionTimestamp.IsZero() && slices.Contains(source.Spec.Topics, topic) {
			writers = append(writers, source.Name)
		}
	}
	return writers, nil
}

// followSchemas makes the TopicSchemas of each topic that joined the source,
// unless another source that writes the topic has.
func (r *CustomSourceReconciler) followSchemas(ctx context.Context, source *v1alpha1.CustomSource) error {
	for _, topic := range source.Status.Topics {
		key := client.ObjectKey{Namespace: source.Namespace, Name: v1alpha1.TopicSchemasName(topic.Name)}
		err := r.Client.Get(ctx, key, &v1alpha1.TopicSchemas{})
		if apierrors.IsNotFound(err) {
			err = r.Client.Create(ctx, &v1alpha1.TopicSchemas{
				ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
				Spec:       v1alpha1.TopicSchemasSpec{Topic: topic.Name},
			})
		}
		if err != nil && !apierrors.IsAlreadyExists(err) && !apierrors.HasStatusCause(err, corev1.NamespaceTerminatingCause) {
			return fmt.Errorf("follow the schemas of topic %s: %w", topic.Name, err)
		}
	}
	return nil
}

// sourcesOf are the custom sources that write the topic of a TopicSchemas,
// one of which makes it again once it is gone: it may have been deleted as
// a source came to write its topic.
func (r *CustomSourceReconciler) sourcesOf(ctx context.Context, object client.Object) []ctrl.Request {
	schemas, ok := object.(*v1alpha1.TopicSchemas)
	if !ok {
		return nil
	}
	writers, err := customSourcesWriting(ctx, r.Client, schemas.Namespace, schemas.Spec.Topic)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "find the sources of a topic whose schema history went", "topic", schemas.Spec.Topic)
		return nil
	}
	requests := make([]ctrl.Request, len(writers))
	for i, name := range writers {
		requests[i] = ctrl.Request{NamespacedName: client.ObjectKey{Namespace: schemas.Namespace, Name: name}}
	}
	return requests
}
