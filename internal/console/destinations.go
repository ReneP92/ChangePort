package console

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Destinations reads and changes the customers' Snowflake destinations.
type Destinations interface {
	// List returns a customer's destinations, by name.
	List(ctx context.Context, customerID string) ([]v1alpha1.SnowflakeDestination, error)
	// Get returns a destination, or nil.
	Get(ctx context.Context, customerID, name string) (*v1alpha1.SnowflakeDestination, error)
	// Create creates a destination, whose key the destination controller
	// then generates; or returns ErrDestinationExists.
	Create(ctx context.Context, customerID string, destination *v1alpha1.SnowflakeDestination) error
	// Update writes a destination's spec, refusing a destination changed
	// meanwhile.
	Update(ctx context.Context, destination *v1alpha1.SnowflakeDestination) error
	// Delete deletes a destination, and with it its key.
	Delete(ctx context.Context, destination *v1alpha1.SnowflakeDestination) error
	// RequestChecks asks the destination controller to check the
	// destination's account again, and returns the request, which the
	// checks in the destination's status then answer.
	RequestChecks(ctx context.Context, destination *v1alpha1.SnowflakeDestination) (string, error)
}

// ErrDestinationExists means a destination of that name exists already.
var ErrDestinationExists = errors.New("the destination exists")

// ErrDestinationChanged means the destination changed since it was read.
var ErrDestinationChanged = errors.New("the destination changed meanwhile")

// KubeDestinations keeps destinations as SnowflakeDestination resources,
// through the Kubernetes API as the console's service account.
type KubeDestinations struct {
	Client client.Client
}

var _ Destinations = KubeDestinations{}

// List implements Destinations.
func (k KubeDestinations) List(ctx context.Context, customerID string) ([]v1alpha1.SnowflakeDestination, error) {
	var list v1alpha1.SnowflakeDestinationList
	if err := k.Client.List(ctx, &list, client.InNamespace(namespaceOf(customerID))); err != nil {
		return nil, fmt.Errorf("list the destinations of customer %s: %w", customerID, err)
	}
	slices.SortFunc(list.Items, func(a, b v1alpha1.SnowflakeDestination) int { return strings.Compare(a.Name, b.Name) })
	return list.Items, nil
}

// Get implements Destinations.
func (k KubeDestinations) Get(ctx context.Context, customerID, name string) (*v1alpha1.SnowflakeDestination, error) {
	if snowflake.ValidateName(name) != nil {
		return nil, nil
	}
	var destination v1alpha1.SnowflakeDestination
	err := k.Client.Get(ctx, client.ObjectKey{Namespace: namespaceOf(customerID), Name: name}, &destination)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get destination %s of customer %s: %w", name, customerID, err)
	}
	return &destination, nil
}

// Create implements Destinations.
func (k KubeDestinations) Create(ctx context.Context, customerID string, destination *v1alpha1.SnowflakeDestination) error {
	destination.Namespace = namespaceOf(customerID)
	err := k.Client.Create(ctx, destination)
	if apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("destination %s: %w", destination.Name, ErrDestinationExists)
	}
	if err != nil {
		return fmt.Errorf("create destination %s: %w", destination.Name, err)
	}
	return nil
}

// Update implements Destinations.
func (k KubeDestinations) Update(ctx context.Context, destination *v1alpha1.SnowflakeDestination) error {
	err := k.Client.Update(ctx, destination)
	if apierrors.IsConflict(err) {
		return fmt.Errorf("destination %s: %w", destination.Name, ErrDestinationChanged)
	}
	if err != nil {
		return fmt.Errorf("update destination %s: %w", destination.Name, err)
	}
	return nil
}

// Delete implements Destinations.
func (k KubeDestinations) Delete(ctx context.Context, destination *v1alpha1.SnowflakeDestination) error {
	err := k.Client.Delete(ctx, destination, client.Preconditions{UID: &destination.UID})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete destination %s: %w", destination.Name, err)
	}
	return nil
}

// RequestChecks implements Destinations.
func (k KubeDestinations) RequestChecks(ctx context.Context, destination *v1alpha1.SnowflakeDestination) (string, error) {
	requested := time.Now().UTC().Format(time.RFC3339Nano)
	patch := client.MergeFrom(destination.DeepCopy())
	if destination.Annotations == nil {
		destination.Annotations = map[string]string{}
	}
	destination.Annotations[v1alpha1.CheckRequestAnnotation] = requested
	if err := k.Client.Patch(ctx, destination, patch); err != nil {
		return "", fmt.Errorf("ask for the checks of destination %s: %w", destination.Name, err)
	}
	return requested, nil
}
