package console

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// Sources reads and changes the customers' Postgres CDC sources.
type Sources interface {
	// List returns a customer's sources, by name.
	List(ctx context.Context, customerID string) ([]v1alpha1.PostgresSource, error)
	// Get returns a source, or nil.
	Get(ctx context.Context, customerID, name string) (*v1alpha1.PostgresSource, error)
	// Create creates a source and then its write-once password Secret, which
	// the source owns; or returns ErrSourceExists.
	Create(ctx context.Context, customerID string, source *v1alpha1.PostgresSource, password string) error
	// Update writes a source's spec, refusing a source changed meanwhile.
	Update(ctx context.Context, source *v1alpha1.PostgresSource) error
	// AcknowledgeSchemaChanges leaves admins' acknowledgements of schema
	// changes for the source controller, after those it has yet to take,
	// refusing a source changed meanwhile.
	AcknowledgeSchemaChanges(ctx context.Context, source *v1alpha1.PostgresSource, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) error
	// SetPassword writes a new password Secret and names it in the source.
	SetPassword(ctx context.Context, source *v1alpha1.PostgresSource, password string) error
	// Delete deletes a source; its finalizer drops its slot first.
	Delete(ctx context.Context, source *v1alpha1.PostgresSource) error
	// ConfirmSlotDropped records that the customer dropped a deleted
	// source's slot themselves.
	ConfirmSlotDropped(ctx context.Context, source *v1alpha1.PostgresSource) error
	// RequestCatalog asks the source controller to list the tables of the
	// source's database, and returns the request, which the catalog in the
	// source's status then answers.
	RequestCatalog(ctx context.Context, source *v1alpha1.PostgresSource) (string, error)
}

// CustomSources reads and changes the customers' custom sources
// (docs/custom-sources.md).
type CustomSources interface {
	// List returns a customer's custom sources, by name.
	List(ctx context.Context, customerID string) ([]v1alpha1.CustomSource, error)
	// Get returns a custom source, or nil.
	Get(ctx context.Context, customerID, name string) (*v1alpha1.CustomSource, error)
	// Create creates a custom source, or returns ErrSourceExists.
	Create(ctx context.Context, customerID string, source *v1alpha1.CustomSource) error
	// Update writes a custom source's spec, refusing a source changed
	// meanwhile.
	Update(ctx context.Context, source *v1alpha1.CustomSource) error
	// RotatePassword asks the custom source controller for a new password
	// for the source's user, made after at.
	RotatePassword(ctx context.Context, source *v1alpha1.CustomSource, at time.Time) error
	// Delete deletes a custom source; its finalizer holds it until its
	// user is gone.
	Delete(ctx context.Context, source *v1alpha1.CustomSource) error
	// TopicSchemas returns what became of the schemas of the topics a
	// customer's custom sources write.
	TopicSchemas(ctx context.Context, customerID string) ([]v1alpha1.TopicSchemas, error)
	// AcknowledgeSchemaChanges leaves admins' acknowledgements of a topic's
	// schema changes for the topic's controller, after those it has yet to
	// take, refusing a TopicSchemas changed meanwhile.
	AcknowledgeSchemaChanges(ctx context.Context, schemas *v1alpha1.TopicSchemas, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) error
}

// KubeCustomSources keeps custom sources as CustomSource resources, through
// the Kubernetes API as the console's service account.
type KubeCustomSources struct {
	Client client.Client
}

var _ CustomSources = KubeCustomSources{}

// List implements CustomSources.
func (k KubeCustomSources) List(ctx context.Context, customerID string) ([]v1alpha1.CustomSource, error) {
	var list v1alpha1.CustomSourceList
	if err := k.Client.List(ctx, &list, client.InNamespace(namespaceOf(customerID))); err != nil {
		return nil, fmt.Errorf("list the custom sources of customer %s: %w", customerID, err)
	}
	slices.SortFunc(list.Items, func(a, b v1alpha1.CustomSource) int { return strings.Compare(a.Name, b.Name) })
	return list.Items, nil
}

// Get implements CustomSources.
func (k KubeCustomSources) Get(ctx context.Context, customerID, name string) (*v1alpha1.CustomSource, error) {
	if cdc.ValidateName(name) != nil {
		return nil, nil
	}
	var source v1alpha1.CustomSource
	err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespaceOf(customerID), Name: name}, &source)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get custom source %s of customer %s: %w", name, customerID, err)
	}
	return &source, nil
}

// Create implements CustomSources.
func (k KubeCustomSources) Create(ctx context.Context, customerID string, source *v1alpha1.CustomSource) error {
	source.Namespace = namespaceOf(customerID)
	err := k.Client.Create(ctx, source)
	if apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("custom source %s: %w", source.Name, ErrSourceExists)
	}
	if err != nil {
		return fmt.Errorf("create custom source %s: %w", source.Name, err)
	}
	return nil
}

// TopicSchemas implements CustomSources.
func (k KubeCustomSources) TopicSchemas(ctx context.Context, customerID string) ([]v1alpha1.TopicSchemas, error) {
	var list v1alpha1.TopicSchemasList
	if err := k.Client.List(ctx, &list, client.InNamespace(namespaceOf(customerID))); err != nil {
		return nil, fmt.Errorf("list the topics' schemas of customer %s: %w", customerID, err)
	}
	return list.Items, nil
}

// AcknowledgeSchemaChanges implements CustomSources.
func (k KubeCustomSources) AcknowledgeSchemaChanges(ctx context.Context, schemas *v1alpha1.TopicSchemas, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) error {
	return acknowledgeSchemaChanges(ctx, k.Client, schemas, "topic "+schemas.Spec.Topic, acknowledgements)
}

// Update implements CustomSources.
func (k KubeCustomSources) Update(ctx context.Context, source *v1alpha1.CustomSource) error {
	err := k.Client.Update(ctx, source)
	if apierrors.IsConflict(err) {
		return fmt.Errorf("custom source %s: %w", source.Name, ErrSourceChanged)
	}
	if err != nil {
		return fmt.Errorf("update custom source %s: %w", source.Name, err)
	}
	return nil
}

// RotatePassword implements CustomSources. The patch sets one annotation,
// which no change meanwhile, such as the controller's status, conflicts with.
func (k KubeCustomSources) RotatePassword(ctx context.Context, source *v1alpha1.CustomSource, at time.Time) error {
	patch := client.MergeFrom(source.DeepCopy())
	if source.Annotations == nil {
		source.Annotations = map[string]string{}
	}
	source.Annotations[v1alpha1.RotatePasswordAnnotation] = at.UTC().Format(time.RFC3339)
	if err := k.Client.Patch(ctx, source, patch); err != nil {
		return fmt.Errorf("rotate the password of custom source %s: %w", source.Name, err)
	}
	return nil
}

// Delete implements CustomSources.
func (k KubeCustomSources) Delete(ctx context.Context, source *v1alpha1.CustomSource) error {
	err := k.Client.Delete(ctx, source, client.Preconditions{UID: &source.UID})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete custom source %s: %w", source.Name, err)
	}
	return nil
}

// ErrSourceExists means a source of that name exists already.
var ErrSourceExists = errors.New("the source exists")

// ErrSourceChanged means the source changed since it was read.
var ErrSourceChanged = errors.New("the source changed meanwhile")

// passwordSecretPrefix starts the names of the password Secrets the console
// writes; the admission policy in deploy/base/console allows it no others.
const passwordSecretPrefix = "postgres-password-"

// KubeSources keeps sources as PostgresSource resources, through the
// Kubernetes API as the console's service account.
type KubeSources struct {
	Client client.Client
}

var _ Sources = KubeSources{}

func namespaceOf(customerID string) string {
	return provisioning.Spec{CustomerID: customerID}.Namespace()
}

// List implements Sources.
func (k KubeSources) List(ctx context.Context, customerID string) ([]v1alpha1.PostgresSource, error) {
	var list v1alpha1.PostgresSourceList
	if err := k.Client.List(ctx, &list, client.InNamespace(namespaceOf(customerID))); err != nil {
		return nil, fmt.Errorf("list the sources of customer %s: %w", customerID, err)
	}
	slices.SortFunc(list.Items, func(a, b v1alpha1.PostgresSource) int { return strings.Compare(a.Name, b.Name) })
	return list.Items, nil
}

// Get implements Sources.
func (k KubeSources) Get(ctx context.Context, customerID, name string) (*v1alpha1.PostgresSource, error) {
	if cdc.ValidateName(name) != nil {
		return nil, nil
	}
	var source v1alpha1.PostgresSource
	err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespaceOf(customerID), Name: name}, &source)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get source %s of customer %s: %w", name, customerID, err)
	}
	return &source, nil
}

// Create implements Sources. The source comes first, and waits for its
// password; the Secret then names it as its owner, so that Kubernetes
// deletes the Secret with the source, should anything fail in between.
func (k KubeSources) Create(ctx context.Context, customerID string, source *v1alpha1.PostgresSource, password string) error {
	source.Namespace = namespaceOf(customerID)
	source.Spec.Connection.PasswordSecret = newPasswordSecretName(source.Name)
	err := k.Client.Create(ctx, source)
	if apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("source %s: %w", source.Name, ErrSourceExists)
	}
	if err != nil {
		return fmt.Errorf("create source %s: %w", source.Name, err)
	}
	return k.writePassword(ctx, source, source.Spec.Connection.PasswordSecret, password)
}

// writePassword creates a write-once password Secret that the source owns.
func (k KubeSources) writePassword(ctx context.Context, source *v1alpha1.PostgresSource, name, password string) error {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: source.Namespace, Name: name,
			Labels: map[string]string{"changeport.io/source": source.Name},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: v1alpha1.GroupVersion.String(), Kind: "PostgresSource", Name: source.Name, UID: source.UID,
			}},
		},
		Type:      v1alpha1.PostgresPasswordSecretType,
		Immutable: ptr.To(true),
		Data:      map[string][]byte{v1alpha1.PostgresPasswordKey: []byte(password)},
	}
	if err := k.Client.Create(ctx, secret); err != nil {
		return fmt.Errorf("write the password of source %s: %w", source.Name, err)
	}
	return nil
}

// newPasswordSecretName names a new password Secret of a source, uniquely,
// as a Secret is written once.
func newPasswordSecretName(source string) string {
	suffix := make([]byte, 3)
	_, _ = rand.Read(suffix)
	return fmt.Sprintf("%s%s-%x", passwordSecretPrefix, source, suffix)
}

// Update implements Sources.
func (k KubeSources) Update(ctx context.Context, source *v1alpha1.PostgresSource) error {
	err := k.Client.Update(ctx, source)
	if apierrors.IsConflict(err) {
		return fmt.Errorf("source %s: %w", source.Name, ErrSourceChanged)
	}
	if err != nil {
		return fmt.Errorf("update source %s: %w", source.Name, err)
	}
	return nil
}

// AcknowledgeSchemaChanges implements Sources.
func (k KubeSources) AcknowledgeSchemaChanges(ctx context.Context, source *v1alpha1.PostgresSource, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) error {
	return acknowledgeSchemaChanges(ctx, k.Client, source, "source "+source.Name, acknowledgements)
}

// acknowledgeSchemaChanges adds acknowledgements to the annotation of the
// object that keeps the changes, which errors call what.
func acknowledgeSchemaChanges(ctx context.Context, c client.Client, object client.Object, what string, acknowledgements []v1alpha1.SchemaChangeAcknowledgement) error {
	pending, err := v1alpha1.SchemaAcknowledgements(object)
	if err != nil {
		return err
	}
	value, err := json.Marshal(append(pending, acknowledgements...))
	if err != nil {
		return fmt.Errorf("write the acknowledgements of %s: %w", what, err)
	}
	patch := client.MergeFromWithOptions(object.DeepCopyObject().(client.Object), client.MergeFromWithOptimisticLock{})
	annotations := object.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[v1alpha1.SchemaAcknowledgementsAnnotation] = string(value)
	object.SetAnnotations(annotations)
	err = c.Patch(ctx, object, patch)
	if apierrors.IsConflict(err) {
		return fmt.Errorf("%s: %w", what, ErrSourceChanged)
	}
	if err != nil {
		return fmt.Errorf("acknowledge schema changes of %s: %w", what, err)
	}
	return nil
}

// SetPassword implements Sources.
func (k KubeSources) SetPassword(ctx context.Context, source *v1alpha1.PostgresSource, password string) error {
	name := newPasswordSecretName(source.Name)
	if err := k.writePassword(ctx, source, name, password); err != nil {
		return err
	}
	source.Spec.Connection.PasswordSecret = name
	return k.Update(ctx, source)
}

// Delete implements Sources.
func (k KubeSources) Delete(ctx context.Context, source *v1alpha1.PostgresSource) error {
	err := k.Client.Delete(ctx, source, client.Preconditions{UID: &source.UID})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete source %s: %w", source.Name, err)
	}
	return nil
}

// ConfirmSlotDropped implements Sources.
func (k KubeSources) ConfirmSlotDropped(ctx context.Context, source *v1alpha1.PostgresSource) error {
	patch := client.MergeFromWithOptions(source.DeepCopy(), client.MergeFromWithOptimisticLock{})
	if source.Annotations == nil {
		source.Annotations = map[string]string{}
	}
	source.Annotations[v1alpha1.SlotDroppedAnnotation] = "true"
	if err := k.Client.Patch(ctx, source, patch); err != nil {
		return fmt.Errorf("confirm the slot of source %s dropped: %w", source.Name, err)
	}
	return nil
}

// RequestCatalog implements Sources.
func (k KubeSources) RequestCatalog(ctx context.Context, source *v1alpha1.PostgresSource) (string, error) {
	requested := time.Now().UTC().Format(time.RFC3339Nano)
	patch := client.MergeFrom(source.DeepCopy())
	if source.Annotations == nil {
		source.Annotations = map[string]string{}
	}
	source.Annotations[v1alpha1.CatalogRequestAnnotation] = requested
	if err := k.Client.Patch(ctx, source, patch); err != nil {
		return "", fmt.Errorf("ask for the tables of source %s: %w", source.Name, err)
	}
	return requested, nil
}
