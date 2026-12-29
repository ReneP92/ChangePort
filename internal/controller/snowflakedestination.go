package controller

import (
	"cmp"
	"context"
	"crypto/rsa"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
)

// Warehouses is what the controller does in destinations' Snowflake
// accounts; snowflake.Checker does it.
type Warehouses interface {
	// Check checks the account for a destination.
	Check(ctx context.Context, target snowflake.Target) snowflake.Report
}

var _ Warehouses = snowflake.Checker{}

// SnowflakeDestinationReconciler readies every SnowflakeDestination for the
// sink (docs/snowflake.md). The sink merges the tables and reports their
// progress in the destination's status; this controller does the rest:
//
//   - it generates the destination's key into a Secret the destination owns,
//     which goes with it, and puts the public half in the status for the
//     console's setup SQL;
//   - it refuses what breaks a guardrail: a table the source does not sync,
//     or a topic that has not joined the custom source, two tables of one
//     warehouse table, two destinations of one source into one schema, and
//     a warehouse table another destination delivers into;
//   - it runs the checks of the customer's account with the key, when the
//     destination or its key changes, when the console asks, and again while
//     they fail, but not while the destination is stopped;
//   - it sums up the tables' progress in the phase and Ready.
//
// Deleting a destination leaves the customer's warehouse tables, which are
// theirs, and the user, role and network policy, which the customer drops
// with snowflake.CleanupSQL.
type SnowflakeDestinationReconciler struct {
	Client     client.Client
	Warehouses Warehouses
	// ResyncInterval is how often a destination is looked at again without
	// a change, as for a guardrail of another destination.
	ResyncInterval time.Duration
	// CheckTimeout bounds the checks; defaultCheckTimeout by default.
	CheckTimeout time.Duration
	// Now is the time the checks ran; time.Now by default.
	Now func() time.Time
}

// SetupWithManager registers the reconciler with mgr.
func (r *SnowflakeDestinationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.SnowflakeDestination{}).
		// A destination refuses the tables its source does not sync, and the
		// topics that have not joined its custom source.
		Watches(&v1alpha1.PostgresSource{}, handler.EnqueueRequestsFromMapFunc(r.destinationsOfSource)).
		Watches(&v1alpha1.CustomSource{}, handler.EnqueueRequestsFromMapFunc(r.destinationsOfSource)).
		Named("snowflakedestination").
		WithOptions(controller.Options{MaxConcurrentReconciles: 4}).
		Complete(r)
}

// destinationsOfSource returns the destinations that read a source.
func (r *SnowflakeDestinationReconciler) destinationsOfSource(ctx context.Context, obj client.Object) []ctrl.Request {
	var list v1alpha1.SnowflakeDestinationList
	if err := r.Client.List(ctx, &list, client.InNamespace(obj.GetNamespace())); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list the destinations of a source", "source", obj.GetName())
		return nil
	}
	var requests []ctrl.Request
	for _, destination := range list.Items {
		_, custom := obj.(*v1alpha1.CustomSource)
		if destination.SourceName() == obj.GetName() && destination.Custom() == custom {
			requests = append(requests, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&destination)})
		}
	}
	return requests
}

// Reconcile implements reconcile.Reconciler.
func (r *SnowflakeDestinationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	result, err := r.reconcile(ctx, req)
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return result, err
}

func (r *SnowflakeDestinationReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var destination v1alpha1.SnowflakeDestination
	if err := r.Client.Get(ctx, req.NamespacedName, &destination); err != nil {
		if apierrors.IsNotFound(err) {
			forgetDestinationMetrics(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// As the destination is now; the status this reconcile writes comes
	// back as another.
	recordDestination(&destination)
	names, err := snowflake.NamesFor(destination.Name, destination.Spec.ID)
	if err != nil || !destination.DeletionTimestamp.IsZero() {
		// The CRD's validation keeps such names out, and a deleted
		// destination's key Secret goes with it.
		return ctrl.Result{}, nil
	}
	status := destination.Status.DeepCopy()
	key, err := r.key(ctx, &destination)
	if errors.Is(err, errKeySecretTaken) {
		status.Phase = v1alpha1.PhaseFailed
		setDestinationCondition(status, destination.Generation, metav1.Condition{
			Type: v1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: v1alpha1.DestinationReasonRefused,
			Message: fmt.Sprintf("The Secret %s%s, which would hold the destination's key, is another Secret; Changeport's operators remove it.", v1alpha1.SnowflakeKeySecretPrefix, destination.Name),
		})
		return ctrl.Result{RequeueAfter: r.ResyncInterval}, r.updateStatus(ctx, &destination, status)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	public, err := snowflake.PublicKey(&key.PublicKey)
	if err != nil {
		return ctrl.Result{}, err
	}
	if status.PublicKey != "" && status.PublicKey != public {
		// The customer's user has the old key, which the checks find.
		ctrl.LoggerFrom(ctx).Info("the destination has a new key; its checks run again", "destination", destination.Name)
		status.Checks = nil
	}
	status.PublicKey = public
	if destination.Status.PublicKey != public {
		// The console shows the setup SQL, which holds the key, as soon as
		// the destination is created: the key is written before the checks,
		// which take up to minutes against a slow or mistyped account.
		destination.Status.PublicKey, destination.Status.Checks = public, status.Checks
		if err := r.Client.Status().Update(ctx, &destination); err != nil {
			return ctrl.Result{}, fmt.Errorf("write the public key: %w", err)
		}
	}

	source, missing, err := r.source(ctx, &destination)
	if err != nil {
		return ctrl.Result{}, err
	}
	others, err := r.sameSchema(ctx, &destination)
	if err != nil {
		return ctrl.Result{}, err
	}
	refused := sharesSchema(&destination, others)
	syncDestinationTables(&destination, source, others, status, r.now())
	if source != nil {
		recordStreaming(&destination, status.Tables, source.postgres)
	}
	requeue, checked := r.ResyncInterval, false
	if refused == "" && source != nil && destination.Spec.State != v1alpha1.StateStopped {
		if r.checksDue(&destination, status) {
			checked = r.runChecks(ctx, &destination, names, key, status)
		}
		if retry := r.retryIn(status); retry > 0 && retry < requeue {
			requeue = retry
		}
	}
	// Checked is of the generation the checks last ran for.
	checksGeneration := destination.Generation
	if status.Checks != nil {
		checksGeneration = status.Checks.Generation
	}
	setDestinationCondition(status, checksGeneration, checkedCondition(status))
	setDestinationCondition(status, destination.Generation, destinationReady(&destination, missing, refused, status))
	err = r.updateStatus(ctx, &destination, status)
	if checked && apierrors.IsConflict(err) {
		// The sink wrote the status meanwhile: the checks' outcome, which
		// took seconds and resumed the warehouse, is kept, and the rest
		// is worked out again from the new status.
		return ctrl.Result{RequeueAfter: time.Second}, r.keepChecks(ctx, &destination, status)
	}
	return ctrl.Result{RequeueAfter: requeue}, err
}

// keepChecks writes the checks' outcome and the public key into the
// destination's current status.
func (r *SnowflakeDestinationReconciler) keepChecks(ctx context.Context, destination *v1alpha1.SnowflakeDestination, status *v1alpha1.SnowflakeDestinationStatus) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current v1alpha1.SnowflakeDestination
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(destination), &current); err != nil {
			return err
		}
		current.Status.Checks, current.Status.PublicKey = status.Checks, status.PublicKey
		return r.Client.Status().Update(ctx, &current)
	})
}

// errKeySecretTaken: a Secret of the key Secret's name is not a key Secret.
var errKeySecretTaken = errors.New("the key Secret's name is another Secret's")

// key returns the destination's private key, which it generates into the
// destination's key Secret, owned by the destination, the first time. A key
// Secret that another destination of the name left, which the garbage
// collector has yet to delete, or that holds no key, gets a new key; a
// Secret of the name of another type is errKeySecretTaken, as a Secret's
// type cannot change.
func (r *SnowflakeDestinationReconciler) key(ctx context.Context, destination *v1alpha1.SnowflakeDestination) (*rsa.PrivateKey, error) {
	var secret corev1.Secret
	name := v1alpha1.SnowflakeKeySecretPrefix + destination.Name
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: destination.Namespace, Name: name}, &secret)
	if client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("get the key Secret %s: %w", name, err)
	}
	if err == nil && string(secret.Type) != v1alpha1.SnowflakeKeySecretType {
		return nil, errKeySecretTaken
	}
	if err == nil && metav1.IsControlledBy(&secret, destination) {
		if key, err := snowflake.ParsePrivateKey(secret.Data[v1alpha1.SnowflakePrivateKeyKey]); err == nil {
			return key, nil
		}
	}
	key, pem, err := snowflake.GenerateKey()
	if err != nil {
		return nil, fmt.Errorf("generate the destination's key: %w", err)
	}
	fresh := secret.ResourceVersion == ""
	if !fresh {
		ctrl.LoggerFrom(ctx).Info("replacing a key Secret the destination does not own, or without a key", "destination", destination.Name, "secret", name)
	}
	secret.Namespace, secret.Name, secret.Type = destination.Namespace, name, v1alpha1.SnowflakeKeySecretType
	secret.Labels = map[string]string{
		"app.kubernetes.io/managed-by": provisioning.ManagedBy,
		provisioning.TenantLabel:       strings.TrimPrefix(destination.Namespace, provisioning.NamespacePrefix),
	}
	secret.OwnerReferences = nil
	if err := controllerutil.SetControllerReference(destination, &secret, r.Client.Scheme()); err != nil {
		return nil, err
	}
	secret.Data = map[string][]byte{v1alpha1.SnowflakePrivateKeyKey: pem}
	if fresh {
		err = r.Client.Create(ctx, &secret)
	} else {
		err = r.Client.Update(ctx, &secret)
	}
	if err != nil {
		return nil, fmt.Errorf("write the key Secret %s: %w", name, err)
	}
	return key, nil
}

// sourceView is the source a destination reads, of either kind, as
// its tables need it.
type sourceView struct {
	name   string
	custom bool
	// tables are the Postgres source's tables, or the custom source's
	// topics that joined it, as tables.
	tables []v1alpha1.PostgresTable
	// writes are all the custom source's topics, joined or not.
	writes []string
	// postgres is the Postgres source, nil for a custom one.
	postgres *v1alpha1.PostgresSource
}

// has reports whether the source syncs a table, or has a topic joined.
func (s *sourceView) has(table cdc.Table) bool {
	return slices.Contains(s.tables, v1alpha1.PostgresTable{Schema: table.Schema, Name: table.Name})
}

// source returns the source the destination reads, or nil and why the
// destination waits for it.
func (r *SnowflakeDestinationReconciler) source(ctx context.Context, destination *v1alpha1.SnowflakeDestination) (*sourceView, string, error) {
	var source client.Object = &v1alpha1.PostgresSource{}
	if destination.Custom() {
		source = &v1alpha1.CustomSource{}
	}
	name := destination.SourceName()
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: destination.Namespace, Name: name}, source)
	switch {
	case apierrors.IsNotFound(err):
		return nil, fmt.Sprintf("The source %s does not exist.", name), nil
	case err != nil:
		return nil, "", fmt.Errorf("get the source %s: %w", name, err)
	case !source.GetDeletionTimestamp().IsZero():
		return nil, fmt.Sprintf("The source %s is being deleted.", name), nil
	}
	found := &sourceView{name: name, custom: destination.Custom()}
	switch source := source.(type) {
	case *v1alpha1.PostgresSource:
		found.tables, found.postgres = source.Spec.Tables, source
	case *v1alpha1.CustomSource:
		found.writes = source.Spec.Topics
		for _, topic := range source.Status.Topics {
			found.tables = append(found.tables, v1alpha1.PostgresTable{Name: topic.Name})
		}
	}
	return found, "", nil
}

// sameSchema returns the namespace's other destinations into the
// destination's schema, oldest first.
func (r *SnowflakeDestinationReconciler) sameSchema(ctx context.Context, destination *v1alpha1.SnowflakeDestination) ([]v1alpha1.SnowflakeDestination, error) {
	var list v1alpha1.SnowflakeDestinationList
	if err := r.Client.List(ctx, &list, client.InNamespace(destination.Namespace)); err != nil {
		return nil, fmt.Errorf("list the destinations: %w", err)
	}
	var others []v1alpha1.SnowflakeDestination
	for _, other := range list.Items {
		s, o := destination.Spec, other.Spec
		if other.Name != destination.Name && other.DeletionTimestamp.IsZero() && o.Account == s.Account && o.Database == s.Database && o.Schema == s.Schema {
			others = append(others, other)
		}
	}
	slices.SortFunc(others, func(a, b v1alpha1.SnowflakeDestination) int {
		if first(&a, &b) {
			return -1
		}
		return 1
	})
	return others, nil
}

// first reports whether a was created before b, by name when at once.
func first(a, b *v1alpha1.SnowflakeDestination) bool {
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// sharesSchema says, if another destination of the destinations into the
// destination's schema, oldest first, delivers the same source and came
// first, that the destination gives way to it.
func sharesSchema(destination *v1alpha1.SnowflakeDestination, others []v1alpha1.SnowflakeDestination) string {
	i := slices.IndexFunc(others, func(other v1alpha1.SnowflakeDestination) bool {
		return other.Name != destination.Name && other.SourceName() == destination.SourceName() && other.Custom() == destination.Custom() && first(&other, destination)
	})
	if i < 0 {
		return ""
	}
	what := "tables"
	if destination.Custom() {
		what = "topics"
	}
	return fmt.Sprintf("The destination %s already delivers the source %s into %s.%s. Add the %s to it, or deliver them to another schema.",
		others[i].Name, destination.SourceName(), destination.Spec.Database, destination.Spec.Schema, what)
}

// claim is a warehouse table another destination into the schema delivers
// into.
type claim struct {
	destination string
	// landing reports whether the sink has started the table there.
	landing bool
	// older reports whether the other destination came first.
	older bool
}

// beats reports whether the claim wins over the destination's own table: a
// table the sink has started over one it has not, and of two alike, the
// older destination's.
func (c claim) beats(landing bool) bool {
	return c.landing && !landing || c.landing == landing && c.older
}

// landing reports whether the sink has started a table of the state.
func landing(state string) bool {
	return state != v1alpha1.TablePending && state != v1alpha1.TableRefused
}

// claims returns the warehouse tables the other destinations into the
// destination's schema deliver into, each with its strongest claim. Those
// refused, whole or by table, claim nothing.
func claims(destination *v1alpha1.SnowflakeDestination, others []v1alpha1.SnowflakeDestination) map[string]claim {
	all := append([]v1alpha1.SnowflakeDestination{*destination}, others...)
	claimed := map[string]claim{}
	for _, other := range others {
		if sharesSchema(&other, all) != "" {
			continue
		}
		for _, t := range other.SourceTables() {
			state := v1alpha1.TablePending
			if i := slices.IndexFunc(other.Status.Tables, func(s v1alpha1.DestinationTableStatus) bool { return s.Schema == t.Schema && s.Name == t.Name }); i >= 0 {
				state = other.Status.Tables[i].State
			}
			if state == v1alpha1.TableRefused {
				continue
			}
			c := claim{destination: other.Name, landing: landing(state), older: first(&other, destination)}
			name := snowflake.TableWarehouseName(cdc.Table{Schema: t.Schema, Name: t.Name})
			if current, ok := claimed[name]; !ok || c.landing && !current.landing || c.landing == current.landing && c.older && !current.older {
				claimed[name] = c
			}
		}
	}
	return claimed
}

// syncDestinationTables makes the status's tables the spec's, in its order,
// each with its warehouse table, keeping what the sink reported. A table
// that cannot land is Refused, with why; one that no longer is goes back to
// Pending for the sink, but not while the source, which may be why, is
// missing. A table that missed changes stays refused until a resync done
// since puts it right (docs/snowflake.md, Resyncing a table); a custom
// source's topic resumes once it joins again, which the sink stops if
// messages were written to it while it was out (docs/snowflake.md, Custom
// sources' topics).
func syncDestinationTables(destination *v1alpha1.SnowflakeDestination, source *sourceView, others []v1alpha1.SnowflakeDestination, status *v1alpha1.SnowflakeDestinationStatus, now time.Time) {
	specTables := destination.SourceTables()
	tables := make([]cdc.Table, len(specTables))
	for i, t := range specTables {
		tables[i] = cdc.Table{Schema: t.Schema, Name: t.Name}
	}
	claimed := claims(destination, others)
	synced := make([]v1alpha1.DestinationTableStatus, len(tables))
	for i, name := range snowflake.TableNames(tables) {
		j := slices.IndexFunc(status.Tables, func(t v1alpha1.DestinationTableStatus) bool {
			return t.Schema == name.Table.Schema && t.Name == name.Table.Name
		})
		t := v1alpha1.DestinationTableStatus{Schema: name.Table.Schema, Name: name.Table.Name, State: v1alpha1.TablePending}
		if j >= 0 {
			t = status.Tables[j]
		}
		t.WarehouseTable = name.Name
		problem := name.Problem
		// Whether its changes ever merged, which its status keeps while it
		// is refused.
		landed := t.RowsMerged > 0 || t.LatestChangeAt != nil
		inSource := source == nil || source.has(name.Table)
		missed := t.State == v1alpha1.TableRefused && (t.MissedChangesSince != nil || missedChanges(t.Message))
		switch {
		case problem != "":
		case !inSource && destination.Custom():
			problem = topicProblem(source, name, landed)
		case !inSource && landed:
			// Its warehouse table, the customer's, stays.
			problem = fmt.Sprintf("the source %s no longer syncs it, so it stopped; its warehouse table %s keeps its rows", source.name, name.Name)
			missed = true
		case !inSource:
			problem = fmt.Sprintf("the source %s does not sync it; add it to the source first", source.name)
		case source != nil && missed && landed && !resyncedSince(t):
			// Synced again, its topic gets the table's rows as they are, but
			// not the deletes made meanwhile, which its warehouse table
			// would keep, until a resync replaces its rows.
			problem = fmt.Sprintf("the source %s syncs it again, but it missed the changes made while it did not, such as deletes, which its warehouse table %s does not have: resync the table", source.name, name.Name)
		default:
			// While the source is missing, the table stays as it was.
			missed = missed && source == nil
			if c, ok := claimed[name.Name]; ok && c.beats(landing(t.State)) {
				problem = fmt.Sprintf("the destination %s already delivers into its warehouse table %s.%s.%s",
					c.destination, destination.Spec.Database, destination.Spec.Schema, name.Name)
			}
		}
		switch {
		case problem != "":
			t.State, t.Message = v1alpha1.TableRefused, capitalizeFirst(problem)+"."
		case t.State == v1alpha1.TableRefused && source != nil:
			t.State, t.Message = v1alpha1.TablePending, ""
		}
		switch {
		case !missed:
			t.MissedChangesSince = nil
		case t.MissedChangesSince == nil && problem != "":
			t.MissedChangesSince = &metav1.Time{Time: now}
		}
		synced[i] = t
	}
	status.Tables = synced
}

// topicProblem says why a topic that has not joined a custom source cannot
// land.
func topicProblem(source *sourceView, name snowflake.TableName, landed bool) string {
	switch writes := slices.Contains(source.writes, name.Table.Name); {
	case writes && landed:
		return fmt.Sprintf("the topic %s is joining the source %s again, so it stopped until it does; its warehouse table %s keeps its rows", name.Table.Name, source.name, name.Name)
	case writes:
		return fmt.Sprintf("the topic %s has not joined the source %s yet; the source's page says why", name.Table.Name, source.name)
	case landed:
		return fmt.Sprintf("the source %s no longer writes the topic %s, so it stopped; its warehouse table %s keeps its rows", source.name, name.Table.Name, name.Name)
	}
	return fmt.Sprintf("the source %s does not write the topic %s; add it to the source first", source.name, name.Table.Name)
}

// missedChanges reports whether a table's message says it missed changes,
// as the status of a table refused before MissedChangesSince was says.
func missedChanges(message string) bool {
	return strings.Contains(message, "no longer syncs it, so it stopped") || strings.Contains(message, "syncs it again, but it missed the changes")
}

// resyncedSince reports whether a resync of a table that missed changes,
// asked for since, is done, which put it right: one asked for earlier may
// have copied changes from before the table missed some, such as rows
// deleted meanwhile, and the sink fails it (internal/sink, tableCatchUp).
func resyncedSince(t v1alpha1.DestinationTableStatus) bool {
	r := t.Resync
	if r == nil || r.State != v1alpha1.ResyncDone || t.MissedChangesSince == nil {
		return false
	}
	requested, err := time.Parse(time.RFC3339Nano, r.RequestedAt)
	return err == nil && !requested.Before(t.MissedChangesSince.Time)
}

// checksDue reports whether the destination's checks should run: when they
// never ran, the destination changed, the console asked, or they fail and
// their retry is due.
func (r *SnowflakeDestinationReconciler) checksDue(destination *v1alpha1.SnowflakeDestination, status *v1alpha1.SnowflakeDestinationStatus) bool {
	checks := status.Checks
	requested := destination.Annotations[v1alpha1.CheckRequestAnnotation]
	switch {
	case checks == nil || checks.Generation != destination.Generation:
		return true
	case requested != "" && requested != checks.RequestedAt:
		return true
	}
	return checks.FailingSince != nil && r.now().Sub(checks.CheckedAt.Time) >= retryAfter(r.now().Sub(checks.FailingSince.Time))
}

// retryAfter is how long failing checks wait before they run again, by how
// long they have failed: often while the customer is likely setting the
// account up, and seldom for a destination left as it is.
func retryAfter(failing time.Duration) time.Duration {
	switch {
	case failing < 10*time.Minute:
		return time.Minute
	case failing < time.Hour:
		return 5 * time.Minute
	}
	return 30 * time.Minute
}

// retryIn is how soon failing checks run again, or 0 if they pass.
func (r *SnowflakeDestinationReconciler) retryIn(status *v1alpha1.SnowflakeDestinationStatus) time.Duration {
	checks := status.Checks
	if checks == nil || checks.FailingSince == nil {
		return 0
	}
	due := checks.CheckedAt.Add(retryAfter(r.now().Sub(checks.FailingSince.Time)))
	return max(due.Sub(r.now()), time.Second)
}

// defaultCheckTimeout bounds the checks, which would otherwise wait as long
// as gosnowflake retries, or behind the customer's queries on a busy
// warehouse, holding one of the controller's workers.
const defaultCheckTimeout = 2 * time.Minute

// runChecks checks the destination's account with its key, as the sink
// will sign in, and records the outcome, unless the controller stopped
// meanwhile. It reports whether it recorded one.
func (r *SnowflakeDestinationReconciler) runChecks(ctx context.Context, destination *v1alpha1.SnowflakeDestination, names snowflake.Names, key *rsa.PrivateKey, status *v1alpha1.SnowflakeDestinationStatus) bool {
	spec := destination.Spec
	var tables []string
	for _, t := range status.Tables {
		if t.State != v1alpha1.TableRefused {
			tables = append(tables, t.WarehouseTable)
		}
	}
	timeout := cmp.Or(r.CheckTimeout, defaultCheckTimeout)
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	report := r.Warehouses.Check(checkCtx, snowflake.Target{
		Account: snowflake.Account{
			Identifier: spec.Account, User: names.User, Key: key,
			Role: names.Role, Warehouse: spec.Warehouse, Database: spec.Database, Schema: spec.Schema,
		},
		Names:  names,
		Tables: tables,
	})
	if ctx.Err() != nil {
		return false
	}
	timedOut := checkCtx.Err() != nil
	checks := &v1alpha1.DestinationChecks{
		Generation:  destination.Generation,
		RequestedAt: destination.Annotations[v1alpha1.CheckRequestAnnotation],
		CheckedAt:   metav1.NewTime(r.now()),
	}
	for _, result := range report.Results {
		if result.Status == snowflake.Fail && timedOut {
			within := timeout.String()
			if timeout%time.Minute == 0 {
				within = fmt.Sprintf("%d minutes", int(timeout.Minutes()))
			}
			result.Message = "The check did not finish within " + within + ", as when the account does not answer or the warehouse is busy with other queries; Changeport checks again."
		}
		checks.Results = append(checks.Results, v1alpha1.DestinationCheck{Check: string(result.Check), Status: string(result.Status), Message: result.Message})
	}
	if !report.OK() {
		// Failing since the first failure of the destination as it is, so
		// that a change or the console's request retries often again.
		checks.FailingSince = &checks.CheckedAt
		if previous := status.Checks; previous != nil && previous.FailingSince != nil && previous.Generation == checks.Generation && previous.RequestedAt == checks.RequestedAt {
			checks.FailingSince = previous.FailingSince
		}
	}
	status.Checks = checks
	return true
}

// checkedCondition is the destination's Checked condition, from its last
// checks.
func checkedCondition(status *v1alpha1.SnowflakeDestinationStatus) metav1.Condition {
	condition := metav1.Condition{Type: v1alpha1.ConditionChecked, Status: metav1.ConditionFalse, Reason: v1alpha1.DestinationReasonChecking, Message: "Checking the Snowflake account."}
	checks := status.Checks
	switch {
	case checks == nil:
	case checks.FailingSince == nil:
		condition.Status, condition.Reason, condition.Message = metav1.ConditionTrue, v1alpha1.DestinationReasonPassed, "Every check of the Snowflake account passed."
	default:
		condition.Reason, condition.Message = v1alpha1.DestinationReasonChecksFailed, "A check of the Snowflake account did not finish."
		if i := slices.IndexFunc(checks.Results, func(c v1alpha1.DestinationCheck) bool { return c.Status == string(snowflake.Fail) }); i >= 0 {
			condition.Message = checks.Results[i].Message
		}
	}
	return condition
}

// destinationReady sets the destination's phase, and returns its Ready
// condition: what it waits for, or how far its tables are.
func destinationReady(destination *v1alpha1.SnowflakeDestination, missing, refused string, status *v1alpha1.SnowflakeDestinationStatus) metav1.Condition {
	ready := func(phase string, ok metav1.ConditionStatus, reason, message string) metav1.Condition {
		status.Phase = phase
		return metav1.Condition{Type: v1alpha1.ConditionReady, Status: ok, Reason: reason, Message: message}
	}
	checked := checkedCondition(status)
	switch {
	case refused != "":
		return ready(v1alpha1.PhaseFailed, metav1.ConditionFalse, v1alpha1.DestinationReasonRefused, refused)
	case missing != "":
		return ready(v1alpha1.PhasePending, metav1.ConditionFalse, v1alpha1.DestinationReasonWaitingForSource, missing)
	case destination.Spec.State == v1alpha1.StateStopped:
		return ready(v1alpha1.PhaseStopped, metav1.ConditionFalse, v1alpha1.DestinationReasonStopped,
			"The destination is stopped. It catches up when it runs again, while the source's topics still hold its changes.")
	case checked.Status != metav1.ConditionTrue:
		return ready(v1alpha1.PhasePending, metav1.ConditionFalse, v1alpha1.DestinationReasonNotChecked, checked.Message)
	}

	var landing, starting, loading int
	for _, t := range status.Tables {
		switch t.State {
		case v1alpha1.TablePending, v1alpha1.TableCreating:
			landing, starting = landing+1, starting+1
		case v1alpha1.TableLoading:
			landing, loading = landing+1, loading+1
		case v1alpha1.TableMerging:
			landing++
		}
	}
	notLanding := ""
	if left := len(status.Tables) - landing; left > 0 {
		verb := "are"
		if left == 1 {
			verb = "is"
		}
		notLanding = fmt.Sprintf(" %d of %s %s refused or stopped; each table's message says why.", left, tables(len(status.Tables)), verb)
	}
	switch {
	case landing == 0:
		message := "No table lands."
		if first := status.Tables[0]; first.Message != "" {
			message += fmt.Sprintf(" %s: %s", cdc.Table{Schema: first.Schema, Name: first.Name}, first.Message)
		}
		return ready(v1alpha1.PhaseFailed, metav1.ConditionFalse, v1alpha1.DestinationReasonTablesStopped, message)
	case starting == landing:
		return ready(v1alpha1.PhasePending, metav1.ConditionFalse, v1alpha1.DestinationReasonStarting,
			fmt.Sprintf("Waiting for the sink to start %s.%s", tables(starting), notLanding))
	case starting+loading > 0:
		return ready(v1alpha1.DestinationPhaseLoading, metav1.ConditionTrue, v1alpha1.DestinationReasonLoading,
			fmt.Sprintf("Landing the first rows of %d of %s, while the others merge their changes.%s", starting+loading, tables(landing), notLanding))
	}
	return ready(v1alpha1.DestinationPhaseMerging, metav1.ConditionTrue, v1alpha1.DestinationReasonMerging,
		fmt.Sprintf("The changes of %s merge %s.%s", tables(landing), pace(destination), notLanding))
}

// tables is "1 table" or "3 tables".
func tables(n int) string {
	if n == 1 {
		return "1 table"
	}
	return fmt.Sprintf("%d tables", n)
}

// pace says how often a destination's tables catch up.
func pace(destination *v1alpha1.SnowflakeDestination) string {
	seconds := destination.Spec.IntervalSeconds
	switch {
	case destination.Streaming():
		return "as they arrive"
	case seconds <= 60:
		return "every minute"
	case seconds < 3600:
		return fmt.Sprintf("every %d minutes", seconds/60)
	case seconds == 3600:
		return "every hour"
	case seconds < 86400:
		return fmt.Sprintf("every %d hours", seconds/3600)
	}
	return "once a day"
}

func setDestinationCondition(status *v1alpha1.SnowflakeDestinationStatus, generation int64, condition metav1.Condition) {
	condition.ObservedGeneration = generation
	meta.SetStatusCondition(&status.Conditions, condition)
}

func (r *SnowflakeDestinationReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// updateStatus writes status unless it is what the destination already has.
func (r *SnowflakeDestinationReconciler) updateStatus(ctx context.Context, destination *v1alpha1.SnowflakeDestination, status *v1alpha1.SnowflakeDestinationStatus) error {
	status.ObservedGeneration = destination.Generation
	if equality.Semantic.DeepEqual(destination.Status, *status) {
		return nil
	}
	destination.Status = *status
	if err := r.Client.Status().Update(ctx, destination); err != nil {
		return fmt.Errorf("update the status: %w", err)
	}
	return nil
}
