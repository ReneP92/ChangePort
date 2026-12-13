package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hamba/avro/v2"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// CustomTopics reads a customer's topics, for the custom source controller.
type CustomTopics interface {
	// Describe returns those of the named topics that exist.
	Describe(ctx context.Context, namespace string, names []string) (map[string]TopicState, error)
}

// TopicState is what the custom source controller needs to know of a topic.
type TopicState struct {
	// Compacted reports whether its cleanup policy compacts it.
	Compacted bool
	// Ends are its partitions' end offsets.
	Ends map[int32]int64
}

// SubjectRules reads a customer's schema registry's subjects, and sets their
// rules.
type SubjectRules interface {
	// Subjects lists the registry's subjects.
	Subjects(ctx context.Context, namespace string) ([]string, error)
	// Schemas returns a subject's versions, oldest first; none when there
	// is no such subject.
	Schemas(ctx context.Context, namespace, subject string) ([]RegisteredSchema, error)
	// HoldFullyCompatible makes every new version of a subject, its first
	// one included, readable by and able to read every other.
	HoldFullyCompatible(ctx context.Context, namespace, subject string) error
}

// CustomSourceReconciler gives each CustomSource its existence in the
// customer's cluster (docs/custom-sources.md). The customer controller
// renders its Kafka user from the template; this controller:
//   - lets each of its topics join, once it checks that the topic keeps
//     every message and that its schemas meet the rules, notes where each
//     partition ended, and has the registry hold the topic's values fully
//     compatible;
//   - makes a new password when an admin asks, by deleting the user's
//     Secret, which Strimzi writes anew;
//   - once the source is deleted, lets it go when its user is gone; its
//     topics, their schemas and their rules stay.
type CustomSourceReconciler struct {
	Client   client.Client
	Topics   CustomTopics
	Registry SubjectRules
	// PollInterval is how soon a source that is not ready is looked at
	// again: neither Strimzi's Secret nor a topic's coming reconciles it.
	PollInterval time.Duration
	// Now is the time; time.Now by default.
	Now func() time.Time
}

// SetupWithManager registers the reconciler with mgr.
func (r *CustomSourceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.CustomSource{}).
		Named("customsource").
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

// Reconcile implements reconcile.Reconciler.
func (r *CustomSourceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return result, err
}

func (r *CustomSourceReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var source v1alpha1.CustomSource
	if err := r.Client.Get(ctx, req.NamespacedName, &source); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !source.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &source)
	}
	if !controllerutil.ContainsFinalizer(&source, v1alpha1.CustomSourceFinalizer) {
		patch := client.MergeFromWithOptions(source.DeepCopy(), client.MergeFromWithOptimisticLock{})
		controllerutil.AddFinalizer(&source, v1alpha1.CustomSourceFinalizer)
		if err := r.Client.Patch(ctx, &source, patch); err != nil {
			return ctrl.Result{}, fmt.Errorf("add the finalizer: %w", err)
		}
	}

	status := source.Status.DeepCopy()
	user := provisioning.CustomSourceUser(source.Name)
	status.User = user
	secret, err := r.userSecret(ctx, &source)
	if err != nil {
		return ctrl.Result{}, err
	}
	rotating, wait, err := r.rotate(ctx, &source, status, secret)
	if err != nil {
		return ctrl.Result{}, err
	}
	ready := metav1.Condition{
		Type: v1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: v1alpha1.CustomSourceReasonReady,
		Message: fmt.Sprintf("Writes %s as user %s.", countTopics(len(source.Spec.Topics)), user),
	}
	if problem, err := r.joinTopics(ctx, &source, status); err != nil {
		return ctrl.Result{}, err
	} else if problem != nil {
		ready = *problem
	}
	switch {
	case ready.Status == metav1.ConditionFalse:
	case rotating:
		ready = notReady(v1alpha1.CustomSourceReasonRotatingPassword, fmt.Sprintf("Making a new password for user %s. The old one no longer works.", user))
	case secret == nil:
		ready = notReady(v1alpha1.CustomSourceReasonWaitingForUser, fmt.Sprintf("Waiting for Kafka to make user %s's password.", user))
	}
	status.Phase = v1alpha1.CustomSourcePending
	if ready.Status == metav1.ConditionTrue {
		status.Phase = v1alpha1.CustomSourceReady
	}
	if err := r.updateStatus(ctx, &source, status, ready); err != nil {
		return ctrl.Result{}, err
	}
	if status.Phase != v1alpha1.CustomSourceReady && (wait == 0 || r.PollInterval < wait) {
		wait = r.PollInterval
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

func notReady(reason, message string) metav1.Condition {
	return metav1.Condition{Type: v1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

func countTopics(n int) string {
	if n == 1 {
		return "1 topic"
	}
	return fmt.Sprintf("%d topics", n)
}

// userSecret is the Secret Strimzi keeps the source's password in, or nil
// before it has written one.
func (r *CustomSourceReconciler) userSecret(ctx context.Context, source *v1alpha1.CustomSource) (*corev1.Secret, error) {
	var secret corev1.Secret
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: source.Namespace, Name: provisioning.CustomSourceUser(source.Name)}, &secret)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get the password of source %s: %w", source.Name, err)
	}
	return &secret, nil
}

// rotate makes the new password an admin asked for, and reports whether it
// is still being made, or how long a request from the future waits for its
// time. Until Strimzi writes a password made after the request, any older
// one goes; deleting by UID keeps a stale read from deleting a newer one.
// Creation times are in whole seconds, so a password made in the second of
// the request counts as newer.
func (r *CustomSourceReconciler) rotate(ctx context.Context, source *v1alpha1.CustomSource, status *v1alpha1.CustomSourceStatus, secret *corev1.Secret) (bool, time.Duration, error) {
	asked := source.Annotations[v1alpha1.RotatePasswordAnnotation]
	at, err := time.Parse(time.RFC3339, asked)
	if err != nil {
		return false, 0, nil
	}
	if wait := at.Sub(r.now()); wait > 0 {
		return false, wait, nil
	}
	if asked != status.PasswordRotation {
		status.PasswordRotation, status.PasswordRotatedAt = asked, nil
	}
	switch {
	case status.PasswordRotatedAt != nil:
		return false, 0, nil
	case secret == nil:
		return true, 0, nil
	case at.Truncate(time.Second).After(secret.CreationTimestamp.Time):
		uid := secret.UID
		if err := r.Client.Delete(ctx, secret, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return false, 0, fmt.Errorf("delete the old password of source %s: %w", source.Name, err)
		}
		return true, 0, nil
	}
	status.PasswordRotatedAt = secret.CreationTimestamp.DeepCopy()
	return false, 0, nil
}

// joinTopics lets the source's topics join it, and drops those it no longer
// writes. It returns the condition of a topic that cannot join, or of a
// cluster it cannot reach.
func (r *CustomSourceReconciler) joinTopics(ctx context.Context, source *v1alpha1.CustomSource, status *v1alpha1.CustomSourceStatus) (*metav1.Condition, error) {
	status.Topics = slices.DeleteFunc(status.Topics, func(topic v1alpha1.CustomSourceTopic) bool {
		return !slices.Contains(source.Spec.Topics, topic.Name)
	})
	pending := slices.DeleteFunc(slices.Clone(source.Spec.Topics), func(name string) bool {
		return slices.ContainsFunc(status.Topics, func(topic v1alpha1.CustomSourceTopic) bool { return topic.Name == name })
	})
	if len(pending) == 0 {
		return nil, nil
	}
	var postgres v1alpha1.PostgresSourceList
	if err := r.Client.List(ctx, &postgres, client.InNamespace(source.Namespace)); err != nil {
		return nil, fmt.Errorf("list the Postgres sources: %w", err)
	}
	prefixes := make([]string, len(postgres.Items))
	for i, other := range postgres.Items {
		prefixes[i] = other.Name
	}
	var refusals, candidates []string
	for _, topic := range pending {
		if owner := cdc.SourceOfTopic(topic, prefixes); owner != "" {
			refusals = append(refusals, fmt.Sprintf("Topic %s starts with %s., the prefix of Postgres source %s, and only that source writes it.", topic, owner, owner))
		} else {
			candidates = append(candidates, topic)
		}
	}
	if problem := r.join(ctx, source, status, candidates, &refusals); problem != nil {
		return problem, nil
	}
	if len(refusals) > 0 {
		refused := notReady(v1alpha1.CustomSourceReasonTopicRefused, strings.Join(refusals, " "))
		return &refused, nil
	}
	return nil, nil
}

// join checks the candidate topics, adds those that may join to the status,
// and the reasons of those that may not to refusals.
func (r *CustomSourceReconciler) join(ctx context.Context, source *v1alpha1.CustomSource, status *v1alpha1.CustomSourceStatus, candidates []string, refusals *[]string) *metav1.Condition {
	if len(candidates) == 0 {
		return nil
	}
	unreachable := func(what string, err error) *metav1.Condition {
		condition := notReady(v1alpha1.CustomSourceReasonUnreachable, fmt.Sprintf("Changeport can't %s: %v. It keeps trying.", what, err))
		return &condition
	}
	states, err := r.Topics.Describe(ctx, source.Namespace, candidates)
	if err != nil {
		return unreachable("read the source's topics", err)
	}
	subjects, err := r.Registry.Subjects(ctx, source.Namespace)
	if err != nil {
		return unreachable("reach the schema registry", err)
	}
	for _, topic := range candidates {
		state, ok := states[topic]
		if !ok {
			*refusals = append(*refusals, fmt.Sprintf("Topic %s does not exist. Create it, and it joins the source.", topic))
			continue
		}
		if state.Compacted {
			*refusals = append(*refusals, fmt.Sprintf("Topic %s is compacted, and a source's topics keep every message.", topic))
			continue
		}
		why, err := r.schemasRefused(ctx, source.Namespace, topic, subjects)
		if err != nil {
			return unreachable("reach the schema registry", err)
		}
		if why != "" {
			*refusals = append(*refusals, why)
			continue
		}
		if err := r.Registry.HoldFullyCompatible(ctx, source.Namespace, topic+"-value"); err != nil {
			return unreachable("reach the schema registry", err)
		}
		joined := v1alpha1.CustomSourceTopic{Name: topic, JoinedAt: []v1alpha1.PartitionOffset{}}
		for partition, offset := range state.Ends {
			joined.JoinedAt = append(joined.JoinedAt, v1alpha1.PartitionOffset{Partition: partition, Offset: offset})
		}
		slices.SortFunc(joined.JoinedAt, func(a, b v1alpha1.PartitionOffset) int { return int(a.Partition - b.Partition) })
		status.Topics = append(status.Topics, joined)
	}
	slices.SortFunc(status.Topics, func(a, b v1alpha1.CustomSourceTopic) int {
		return slices.Index(source.Spec.Topics, a.Name) - slices.Index(source.Spec.Topics, b.Name)
	})
	return nil
}

// schemasRefused says why a topic's schemas break a custom source's rules,
// or "": its schemas are under <topic>-key and <topic>-value only, its key
// has at most one version, and its values' versions each read what any
// other wrote. Subjects of a topic whose name extends this one's, as
// <topic>-v2-value does, are that topic's.
func (r *CustomSourceReconciler) schemasRefused(ctx context.Context, namespace, topic string, subjects []string) (string, error) {
	key, value := topic+"-key", topic+"-value"
	for _, subject := range subjects {
		rest, ok := strings.CutPrefix(subject, topic+"-")
		if !ok || subject == key || subject == value || strings.HasSuffix(rest, "-key") || strings.HasSuffix(rest, "-value") {
			continue
		}
		return fmt.Sprintf("Topic %s has schemas under %s, and a source's topic has them only under %s and %s.", topic, subject, key, value), nil
	}
	if slices.Contains(subjects, key) {
		versions, err := r.Registry.Schemas(ctx, namespace, key)
		if err != nil {
			return "", err
		}
		if len(versions) > 1 {
			return fmt.Sprintf("The key of topic %s has %d schema versions, and a source's topic keeps one.", topic, len(versions)), nil
		}
	}
	if !slices.Contains(subjects, value) {
		return "", nil
	}
	versions, err := r.Registry.Schemas(ctx, namespace, value)
	if err != nil {
		return "", err
	}
	parsed := make([]avro.Schema, len(versions))
	for i, version := range versions {
		if len(version.References) > 0 {
			return fmt.Sprintf("Version %d of %s refers to other subjects, and a source's topic has its records inline.", version.Version, value), nil
		}
		// Each version in a cache of its own, as they name the same records.
		if parsed[i], err = avro.ParseWithCache(version.Schema, "", &avro.SchemaCache{}); err != nil {
			return fmt.Sprintf("Version %d of %s is no Avro schema: %v.", version.Version, value, err), nil
		}
	}
	compatibility := avro.NewSchemaCompatibility()
	for i := range parsed {
		for j := i + 1; j < len(parsed); j++ {
			if compatibility.Compatible(parsed[i], parsed[j]) != nil || compatibility.Compatible(parsed[j], parsed[i]) != nil {
				return fmt.Sprintf("Versions %d and %d of %s can't each read what the other wrote, and a source's topic keeps every version readable both ways.",
					versions[i].Version, versions[j].Version, value), nil
			}
		}
	}
	return "", nil
}

// finalize lets a deleted source go once its user is: the customer
// controller no longer renders it, and the provisioner deletes it.
func (r *CustomSourceReconciler) finalize(ctx context.Context, source *v1alpha1.CustomSource) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(source, v1alpha1.CustomSourceFinalizer) {
		return ctrl.Result{}, nil
	}
	user := provisioning.CustomSourceUser(source.Name)
	kafkaUser := &unstructured.Unstructured{}
	kafkaUser.SetAPIVersion("kafka.strimzi.io/v1")
	kafkaUser.SetKind("KafkaUser")
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: source.Namespace, Name: user}, kafkaUser)
	if err == nil {
		status := source.Status.DeepCopy()
		status.Phase = v1alpha1.CustomSourceDeleting
		deleting := notReady(v1alpha1.CustomSourceReasonDeleting, fmt.Sprintf("Removing user %s, after which the source's programs can't write.", user))
		if err := r.updateStatus(ctx, source, status, deleting); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: r.PollInterval}, nil
	}
	if !apierrors.IsNotFound(err) {
		return ctrl.Result{}, fmt.Errorf("get user %s: %w", user, err)
	}
	patch := client.MergeFromWithOptions(source.DeepCopy(), client.MergeFromWithOptimisticLock{})
	controllerutil.RemoveFinalizer(source, v1alpha1.CustomSourceFinalizer)
	if err := r.Client.Patch(ctx, source, patch); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove the finalizer: %w", err)
	}
	return ctrl.Result{}, nil
}

// updateStatus writes status, with its Ready condition, unless it is what
// the source already has.
func (r *CustomSourceReconciler) updateStatus(ctx context.Context, source *v1alpha1.CustomSource, status *v1alpha1.CustomSourceStatus, ready metav1.Condition) error {
	status.ObservedGeneration = source.Generation
	ready.ObservedGeneration = source.Generation
	meta.SetStatusCondition(&status.Conditions, ready)
	if equality.Semantic.DeepEqual(source.Status, *status) {
		return nil
	}
	source.Status = *status
	if err := r.Client.Status().Update(ctx, source); err != nil {
		return fmt.Errorf("update the status: %w", err)
	}
	return nil
}

func (r *CustomSourceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// KafkaTopics is the CustomTopics of a customer's Kafka cluster, which it
// reads as the custom source controller's user.
type KafkaTopics struct {
	Client client.Client
	// Bootstrap locates a customer's brokers; nil uses their address
	// inside the Kubernetes cluster.
	Bootstrap func(spec provisioning.Spec) string
}

var _ CustomTopics = (*KafkaTopics)(nil)

// Describe implements CustomTopics.
func (k *KafkaTopics) Describe(ctx context.Context, namespace string, names []string) (map[string]TopicState, error) {
	kafka, err := internalKafka(ctx, k.Client, namespace, provisioning.SourcesUser, k.Bootstrap, "changeport-custom-source-controller")
	if err != nil {
		return nil, err
	}
	defer kafka.Close()
	admin := kadm.NewClient(kafka)
	ends, err := admin.ListEndOffsets(ctx, names...)
	if err != nil {
		return nil, err
	}
	configs, err := admin.DescribeTopicConfigs(ctx, names...)
	if err != nil {
		return nil, err
	}
	return topicStates(ends, configs)
}

// topicStates are the states of the topics that exist, from their end
// offsets and their settings.
func topicStates(ends kadm.ListedOffsets, configs kadm.ResourceConfigs) (map[string]TopicState, error) {
	states := map[string]TopicState{}
	var failed error
	ends.Each(func(offset kadm.ListedOffset) {
		switch {
		case errors.Is(offset.Err, kerr.UnknownTopicOrPartition):
		case offset.Err != nil:
			failed = fmt.Errorf("topic %s: %w", offset.Topic, offset.Err)
		default:
			state := states[offset.Topic]
			if state.Ends == nil {
				state.Ends = map[int32]int64{}
			}
			state.Ends[offset.Partition] = offset.Offset
			states[offset.Topic] = state
		}
	})
	if failed != nil {
		return nil, failed
	}
	described := map[string]bool{}
	for _, config := range configs {
		state, ok := states[config.Name]
		switch {
		case !ok:
			continue
		case errors.Is(config.Err, kerr.UnknownTopicOrPartition):
			// Deleted after its offsets were read.
			delete(states, config.Name)
			continue
		case config.Err != nil:
			return nil, fmt.Errorf("the settings of topic %s: %w", config.Name, config.Err)
		}
		described[config.Name] = true
		for _, entry := range config.Configs {
			if entry.Key == "cleanup.policy" && entry.Value != nil && strings.Contains(*entry.Value, "compact") {
				state.Compacted = true
			}
		}
		states[config.Name] = state
	}
	for topic := range states {
		if !described[topic] {
			return nil, fmt.Errorf("the brokers gave no settings of topic %s", topic)
		}
	}
	return states, nil
}
