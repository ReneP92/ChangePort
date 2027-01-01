package console

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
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
	// RequestResync asks the destination's sink to resync a table, and
	// returns the request, which the table's resync in the destination's
	// status then answers (docs/snowflake.md, Resyncing a table).
	RequestResync(ctx context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error)
	// RequestRowCheck asks the destination's sink to count a table's rows
	// now, and returns the request, which the table's row check in the
	// destination's status then answers (docs/snowflake.md, Row counts).
	RequestRowCheck(ctx context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error)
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

// RequestResync implements Destinations.
func (k KubeDestinations) RequestResync(ctx context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error) {
	return k.request(ctx, destination, v1alpha1.ResyncRequestAnnotation, table)
}

// RequestRowCheck implements Destinations.
func (k KubeDestinations) RequestRowCheck(ctx context.Context, destination *v1alpha1.SnowflakeDestination, table cdc.Table) (string, error) {
	return k.request(ctx, destination, v1alpha1.RowCheckRequestAnnotation, table)
}

// request asks something for a table. The requests of the destination's
// tables share an annotation, a JSON object of each table's request, which
// the request changes only as it was read, reading it again if it changed
// meanwhile, so that requests at once of two tables both stay; it keeps
// only the requests of the destination's tables.
func (k KubeDestinations) request(ctx context.Context, destination *v1alpha1.SnowflakeDestination, annotation string, table cdc.Table) (string, error) {
	requested := time.Now().UTC().Format(time.RFC3339Nano)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current v1alpha1.SnowflakeDestination
		if err := k.Client.Get(ctx, client.ObjectKeyFromObject(destination), &current); err != nil {
			return err
		}
		patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
		value, err := withRequest(current.Annotations[annotation], current.SourceTables(), table, requested)
		if err != nil {
			return err
		}
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		current.Annotations[annotation] = value
		if err := k.Client.Patch(ctx, &current, patch); err != nil {
			return err
		}
		*destination = current
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("write %s for %s in destination %s: %w", annotation, table, destination.Name, err)
	}
	return requested, nil
}

// withRequest is an annotation of the destination's tables' requests with a table's new request, keeping only the requests of its tables; a
// value that is no JSON object is replaced.
func withRequest(value string, tables []v1alpha1.PostgresTable, table cdc.Table, requested string) (string, error) {
	requests := map[string]string{}
	if value != "" {
		_ = json.Unmarshal([]byte(value), &requests)
	}
	kept := map[string]string{table.String(): requested}
	for _, t := range tables {
		name := cdc.Table{Schema: t.Schema, Name: t.Name}.String()
		if request, ok := requests[name]; ok && name != table.String() {
			kept[name] = request
		}
	}
	encoded, err := json.Marshal(kept)
	return string(encoded), err
}
