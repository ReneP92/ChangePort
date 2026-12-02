package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/snowflake"
)

var destinationAdminsOnly = problem(http.StatusForbidden, "Admins only", "Ask an admin of your organization to change Snowflake destinations.")

// destinationCaller returns the caller's customer for the destinations'
// routes, or the problem why there is none; admin asks for an organization
// admin.
func (s *Server) destinationCaller(ctx context.Context, admin bool) (*customerContext, *api.Problem, error) {
	customer, principal, refused, err := s.customerOf(ctx)
	if err != nil || refused != nil {
		return nil, refused, err
	}
	if admin && !principal.Admin() {
		return nil, &destinationAdminsOnly, nil
	}
	return &customerContext{customer: customer, principal: principal}, nil, nil
}

// defaultKeyWait is how long creating a destination waits for the
// destination controller to generate its key, so that the answer holds the
// setup SQL.
const defaultKeyWait = 10 * time.Second

// GetDestinationOptions implements api.StrictServerInterface.
func (s *Server) GetDestinationOptions(ctx context.Context, _ api.GetDestinationOptionsRequestObject) (api.GetDestinationOptionsResponseObject, error) {
	_, refused, err := s.destinationCaller(ctx, false)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.GetDestinationOptions403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetDestinationOptions404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	options := api.GetDestinationOptions200JSONResponse{
		DefaultIntervalSeconds: snowflake.DefaultIntervalSeconds,
		MaxTables:              snowflake.MaxTables,
		MaxNameLength:          snowflake.MaxDestinationNameLength,
		EgressAddresses:        append([]string{}, s.egress...),
	}
	for _, pace := range snowflake.Paces {
		options.Paces = append(options.Paces, api.Pace{IntervalSeconds: pace.IntervalSeconds, Label: pace.Label, CreditsPerMonth: float32(pace.CreditsPerMonth)})
	}
	return options, nil
}

// ListDestinationTables implements api.StrictServerInterface: the table
// picker, each of the source's tables with its warehouse table and why it
// cannot land, if it cannot.
func (s *Server) ListDestinationTables(ctx context.Context, request api.ListDestinationTablesRequestObject) (api.ListDestinationTablesResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, false)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.ListDestinationTables403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ListDestinationTables404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	source, err := s.sources.Get(ctx, caller.id(), request.Params.Source)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return api.ListDestinationTables400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("source",
			fmt.Sprintf("There is no Postgres source %s.", request.Params.Source)))}, nil
	}
	list := api.ListDestinationTables200JSONResponse{Tables: []api.DestinationTable{}}
	all := snowflake.TableNames(specTables(source))
	starts := s.topicStarts(ctx, caller.id(), source)
	for _, t := range specTables(source) {
		// A table alone, as a destination of it would have it: tables
		// that would share a warehouse table may still land apart.
		name := snowflake.TableNames([]cdc.Table{t})[0]
		table := api.DestinationTable{Schema: t.Schema, Name: t.Name, WarehouseTable: name.Name, Available: name.Problem == ""}
		if name.Problem != "" {
			table.Reason = ptr.To(capitalizeFirst(name.Problem) + ".")
		} else if topic := cdc.TopicName(source.Name, t); starts[topic] > 0 {
			// A destination lands a table from the source's first copy of
			// it, which the sink stops without (internal/sink, positionProblem).
			table.Available = false
			table.Reason = ptr.To(fmt.Sprintf("Its topic %s no longer holds the source's first copy of its rows, which retention dropped, so it can land once Changeport can resync tables.", topic))
		}
		var shares []string
		for _, other := range all {
			if other.Table != t && other.Name == name.Name {
				shares = append(shares, other.Table.String())
			}
		}
		if len(shares) > 0 {
			table.SharesWarehouseTableWith = &shares
		}
		list.Tables = append(list.Tables, table)
	}
	return list, nil
}

// topicStarts returns the first offset each of a source's topics holds, by
// name; none when Kafka cannot say, as the picker is no less useful
// without them.
func (s *Server) topicStarts(ctx context.Context, customerID string, source *v1alpha1.PostgresSource) map[string]int64 {
	tables := specTables(source)
	topics := make([]string, len(tables))
	for i, t := range tables {
		topics[i] = cdc.TopicName(source.Name, t)
	}
	starts, err := s.clusters.TopicStarts(ctx, customerID, topics)
	if err != nil {
		s.logger.WarnContext(ctx, "could not read where the source's topics start", "customer", customerID, "source", source.Name, "error", err.Error())
		return nil
	}
	return starts
}

// ListDestinations implements api.StrictServerInterface.
func (s *Server) ListDestinations(ctx context.Context, _ api.ListDestinationsRequestObject) (api.ListDestinationsResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, false)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.ListDestinations403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ListDestinations404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	destinations, err := s.destinations.List(ctx, caller.id())
	if err != nil {
		return nil, err
	}
	caughtUp := s.caughtUp(ctx, caller.id())
	list := api.ListDestinations200JSONResponse{Destinations: make([]api.Destination, 0, len(destinations))}
	for i := range destinations {
		list.Destinations = append(list.Destinations, s.toAPIDestination(ctx, &destinations[i], caughtUp))
	}
	return list, nil
}

// GetDestination implements api.StrictServerInterface.
func (s *Server) GetDestination(ctx context.Context, request api.GetDestinationRequestObject) (api.GetDestinationResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, false)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.GetDestination403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	destination, p, err := s.existingDestination(ctx, caller, request.Destination)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.GetDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	}
	return api.GetDestination200JSONResponse(s.toAPIDestination(ctx, destination, s.caughtUp(ctx, caller.id()))), nil
}

func noSuchDestination(name string) api.Problem {
	return problem(http.StatusNotFound, "No such destination", fmt.Sprintf("There is no Snowflake destination %s.", name))
}

func invalidDestination(field, detail string) api.Problem {
	p := problem(http.StatusBadRequest, "Invalid destination", detail)
	p.Field = &field
	return p
}

// existingDestination returns the request's destination, or the problem why
// there is none to act on.
func (s *Server) existingDestination(ctx context.Context, caller *customerContext, name string) (*v1alpha1.SnowflakeDestination, *api.Problem, error) {
	destination, err := s.destinations.Get(ctx, caller.id(), name)
	if err != nil {
		return nil, nil, err
	}
	if destination == nil {
		p := noSuchDestination(name)
		return nil, &p, nil
	}
	return destination, nil, nil
}

var destinationDeleting = problem(http.StatusConflict, "The destination is being deleted", "A deleted destination cannot change.")

// objectName reads a database, schema or warehouse the customer entered, as
// snowflake.ObjectName does, or says what is wrong with it.
func objectName(field, what, input string) (string, *api.Problem) {
	if strings.TrimSpace(input) == "" {
		p := invalidDestination(field, fmt.Sprintf("Enter the %s.", what))
		return "", &p
	}
	name, err := snowflake.ObjectName(input)
	if err != nil {
		p := invalidDestination(field, fmt.Sprintf("The %s: %s.", what, err))
		return "", &p
	}
	return name, nil
}

// validPace reports whether a destination may catch up at the interval.
func validPace(seconds int32) bool {
	return slices.ContainsFunc(snowflake.Paces, func(p snowflake.Pace) bool { return p.IntervalSeconds == seconds })
}

var invalidPace = invalidDestination("intervalSeconds", "Choose one of the paces, from about a minute to once a day.")

// destinationTablesProblem says what stops a destination of the source
// from delivering the tables into its place, if anything, as the
// destination controller would refuse it or them, in its words: tables the
// source does not sync, whose warehouse tables collide or are Changeport's,
// an older destination of the source into the schema, or a warehouse table
// another destination into the schema has the stronger claim on.
func (s *Server) destinationTablesProblem(ctx context.Context, caller *customerContext, destination *v1alpha1.SnowflakeDestination, source *v1alpha1.PostgresSource, tables []cdc.Table) (*api.Problem, error) {
	switch {
	case len(tables) == 0:
		p := invalidDestination("tables", "Choose at least one table.")
		return &p, nil
	case len(tables) > snowflake.MaxTables:
		p := invalidDestination("tables", fmt.Sprintf("Choose at most %d tables; deliver the others in another destination.", snowflake.MaxTables))
		return &p, nil
	}
	for i, t := range tables {
		if slices.Contains(tables[:i], t) {
			p := invalidDestination("tables", fmt.Sprintf("Choose each table once; %s is there twice.", t))
			return &p, nil
		}
		if !slices.Contains(specTables(source), t) {
			p := invalidDestination("tables", fmt.Sprintf("%s: the source %s does not sync it; add it to the source first.", t, source.Name))
			return &p, nil
		}
	}
	names := snowflake.TableNames(tables)
	for _, name := range names {
		if name.Problem != "" {
			p := invalidDestination("tables", fmt.Sprintf("%s: %s.", name.Table, name.Problem))
			return &p, nil
		}
	}
	others, err := s.destinations.List(ctx, caller.id())
	if err != nil {
		return nil, err
	}
	for i := range others {
		other := &others[i]
		o, d := other.Spec, destination.Spec
		if other.Name == destination.Name || other.DeletionTimestamp != nil || o.Account != d.Account || o.Database != d.Database || o.Schema != d.Schema {
			continue
		}
		// A destination the controller refused, such as for giving way to
		// an older one of its source, claims nothing.
		if ready := meta.FindStatusCondition(other.Status.Conditions, v1alpha1.ConditionReady); ready != nil && ready.Reason == v1alpha1.DestinationReasonRefused {
			continue
		}
		older := olderDestination(other, destination)
		if o.Source == d.Source && older {
			p := problem(http.StatusConflict, "The schema has a destination of the source",
				fmt.Sprintf("The destination %s already delivers the source %s into %s.%s. Add the tables to it, or deliver them to another schema.",
					other.Name, d.Source, d.Database, d.Schema))
			return &p, nil
		}
		theirs := snowflake.TableNames(cdcTables(o.Tables))
		for _, name := range names {
			j := slices.IndexFunc(theirs, func(t snowflake.TableName) bool { return t.Problem == "" && t.Name == name.Name })
			if j < 0 {
				continue
			}
			// A table the sink has started beats one it has not, and of
			// two alike, the older destination's, as the controller's
			// claims have it; a table it refused claims nothing.
			theirState, ours := tableState(other, theirs[j].Table), tableState(destination, name.Table)
			if theirState == v1alpha1.TableRefused {
				continue
			}
			theirsLanding, oursLanding := landingState(theirState), landingState(ours)
			if theirsLanding && !oursLanding || theirsLanding == oursLanding && older {
				p := problem(http.StatusConflict, "The warehouse table is another destination's",
					fmt.Sprintf("%s: the destination %s already delivers into its warehouse table %s.%s.%s; deliver it to another schema.",
						name.Table, other.Name, d.Database, d.Schema, name.Name))
				return &p, nil
			}
		}
	}
	return nil, nil
}

// olderDestination reports whether a was created before b, by name when at
// once, as the controller orders them; a destination not yet created is
// the newest.
func olderDestination(a, b *v1alpha1.SnowflakeDestination) bool {
	switch {
	case b.CreationTimestamp.IsZero():
		return true
	case !a.CreationTimestamp.Equal(&b.CreationTimestamp):
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// tableState is a destination's table's state, as its status has it, or
// Pending.
func tableState(destination *v1alpha1.SnowflakeDestination, table cdc.Table) string {
	i := slices.IndexFunc(destination.Status.Tables, func(t v1alpha1.DestinationTableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name })
	if i < 0 {
		return v1alpha1.TablePending
	}
	return destination.Status.Tables[i].State
}

// landingState reports whether the sink has started a table of the state.
func landingState(state string) bool {
	return state != v1alpha1.TablePending && state != v1alpha1.TableRefused
}

// CreateDestination implements api.StrictServerInterface: it creates a
// destination of one of the customer's sources, and waits a moment for its
// key, so that the answer holds the setup SQL.
func (s *Server) CreateDestination(ctx context.Context, request api.CreateDestinationRequestObject) (api.CreateDestinationResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.CreateDestination403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.CreateDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case request.Body == nil:
		return api.CreateDestination400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("name", "Describe the destination."))}, nil
	}
	answer := func(p api.Problem) (api.CreateDestinationResponseObject, error) {
		if p.Status == http.StatusConflict {
			return api.CreateDestination409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
		}
		return api.CreateDestination400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	}
	body := *request.Body
	if err := snowflake.ValidateName(body.Name); err != nil {
		return answer(invalidDestination("name", capitalizeFirst(err.Error())+"."))
	}
	if existing, err := s.destinations.Get(ctx, caller.id(), body.Name); err != nil {
		return nil, err
	} else if existing != nil {
		return answer(invalidDestination("name", fmt.Sprintf("A destination named %s exists.", body.Name)))
	}
	source, err := s.sources.Get(ctx, caller.id(), body.Source)
	switch {
	case err != nil:
		return nil, err
	case source == nil:
		return answer(invalidDestination("source", fmt.Sprintf("There is no Postgres source %s.", body.Source)))
	case source.DeletionTimestamp != nil:
		return answer(problem(http.StatusConflict, "The source is being deleted", fmt.Sprintf("The source %s is being deleted, so nothing can deliver its tables.", source.Name)))
	}
	account, err := snowflake.NormalizeAccount(body.Account)
	if err != nil {
		return answer(invalidDestination("account", capitalizeFirst(err.Error())+"."))
	}
	var place snowflake.Place
	for _, object := range []struct {
		field, what, input string
		name               *string
	}{
		{"database", "database", body.Database, &place.Database},
		{"schema", "schema", body.Schema, &place.Schema},
		{"warehouse", "warehouse", body.Warehouse, &place.Warehouse},
	} {
		name, p := objectName(object.field, object.what, object.input)
		if p != nil {
			return answer(*p)
		}
		*object.name = name
	}
	interval := int32(snowflake.DefaultIntervalSeconds)
	if body.IntervalSeconds != nil {
		interval = *body.IntervalSeconds
	}
	if !validPace(interval) {
		return answer(invalidPace)
	}
	destination := &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Name: body.Name},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID: snowflake.NewID(), Source: source.Name, Account: account,
			Database: place.Database, Schema: place.Schema, Warehouse: place.Warehouse,
			Tables:  toSpecTables(toTables(&body.Tables)),
			Deletes: v1alpha1.DeletesMark, IntervalSeconds: interval, State: v1alpha1.StateRunning,
		},
	}
	if p, err := s.destinationTablesProblem(ctx, caller, destination, source, toTables(&body.Tables)); err != nil {
		return nil, err
	} else if p != nil {
		return answer(*p)
	}
	if err := s.destinations.Create(ctx, caller.id(), destination); errors.Is(err, ErrDestinationExists) {
		return answer(invalidDestination("name", fmt.Sprintf("A destination named %s exists.", body.Name)))
	} else if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "destination created", "destination", destination.Name, "source", source.Name,
		"account", account, "database", place.Database, "schema", place.Schema, "warehouse", place.Warehouse,
		"tables", len(destination.Spec.Tables), "interval_seconds", interval)
	return api.CreateDestination201JSONResponse(s.toAPIDestination(ctx, s.withKey(ctx, caller, destination), nil)), nil
}

// withKey waits a moment for the destination controller to generate a new
// destination's key, and returns the destination as it then is.
func (s *Server) withKey(ctx context.Context, caller *customerContext, destination *v1alpha1.SnowflakeDestination) *v1alpha1.SnowflakeDestination {
	ctx, cancel := context.WithTimeout(ctx, cmp.Or(s.keyWait, defaultKeyWait))
	defer cancel()
	for {
		current, err := s.destinations.Get(ctx, caller.id(), destination.Name)
		switch {
		case err != nil || current == nil:
			// The destination as created serves; the page asks again.
			return destination
		case current.Status.PublicKey != "":
			return current
		}
		destination = current
		select {
		case <-ctx.Done():
			return destination
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// ChangeDestination implements api.StrictServerInterface.
func (s *Server) ChangeDestination(ctx context.Context, request api.ChangeDestinationRequestObject) (api.ChangeDestinationResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.ChangeDestination403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ChangeDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case request.Body == nil:
		return api.ChangeDestination400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("tables", "Describe the change."))}, nil
	}
	answer := func(p api.Problem) (api.ChangeDestinationResponseObject, error) {
		switch p.Status {
		case http.StatusNotFound:
			return api.ChangeDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(p)}, nil
		case http.StatusConflict:
			return api.ChangeDestination409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
		}
		return api.ChangeDestination400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	}
	// The controller and the sink write the destination's status often, as
	// tables merge, each time changing the destination's version: a change
	// that finds the destination changed is made again on the destination
	// as it then is, as it names only the fields it changes.
	for attempt := 1; ; attempt++ {
		destination, changes, p, err := s.changedDestination(ctx, caller, request.Destination, *request.Body)
		switch {
		case err != nil:
			return nil, err
		case p != nil:
			return answer(*p)
		}
		err = s.destinations.Update(ctx, destination)
		if errors.Is(err, ErrDestinationChanged) && attempt < changeAttempts {
			continue
		}
		if errors.Is(err, ErrDestinationChanged) {
			return answer(problem(http.StatusConflict, "The destination changed meanwhile", "Look at it again, and change it then."))
		} else if err != nil {
			return nil, err
		}
		s.audit(ctx, caller.principal, caller.id(), "destination changed", append([]any{"destination", destination.Name}, changes...)...)
		return api.ChangeDestination200JSONResponse(s.toAPIDestination(ctx, destination, s.caughtUp(ctx, caller.id()))), nil
	}
}

// changeAttempts is how often a change is made before it gives way to
// others changing the destination.
const changeAttempts = 5

// changedDestination reads the destination and applies the change to it,
// returning it with the change's fields for the audit, or the problem why
// it cannot change.
func (s *Server) changedDestination(ctx context.Context, caller *customerContext, name string, body api.DestinationChange) (*v1alpha1.SnowflakeDestination, []any, *api.Problem, error) {
	destination, p, err := s.existingDestination(ctx, caller, name)
	switch {
	case err != nil || p != nil:
		return nil, nil, p, err
	case destination.DeletionTimestamp != nil:
		return nil, nil, &destinationDeleting, nil
	}
	var changes []any
	if body.Tables != nil {
		source, err := s.sources.Get(ctx, caller.id(), destination.Spec.Source)
		switch {
		case err != nil:
			return nil, nil, nil, err
		case source == nil:
			p := problem(http.StatusConflict, "The source is gone", fmt.Sprintf("The source %s does not exist, so the destination's tables cannot change.", destination.Spec.Source))
			return nil, nil, &p, nil
		}
		tables := toTables(body.Tables)
		if p, err := s.destinationTablesProblem(ctx, caller, destination, source, tables); err != nil || p != nil {
			return nil, nil, p, err
		}
		destination.Spec.Tables = toSpecTables(tables)
		changes = append(changes, "tables", len(tables))
	}
	if body.Warehouse != nil {
		name, p := objectName("warehouse", "warehouse", *body.Warehouse)
		if p != nil {
			return nil, nil, p, nil
		}
		destination.Spec.Warehouse = name
		changes = append(changes, "warehouse", name)
	}
	if body.IntervalSeconds != nil {
		if !validPace(*body.IntervalSeconds) {
			return nil, nil, &invalidPace, nil
		}
		destination.Spec.IntervalSeconds = *body.IntervalSeconds
		changes = append(changes, "interval_seconds", *body.IntervalSeconds)
	}
	if body.State != nil {
		if !body.State.Valid() {
			p := invalidDestination("state", "Choose Running or Stopped.")
			return nil, nil, &p, nil
		}
		destination.Spec.State = string(*body.State)
		changes = append(changes, "state", destination.Spec.State)
	}
	return destination, changes, nil, nil
}

// DeleteDestination implements api.StrictServerInterface: it deletes the
// destination and its key, and answers with the SQL that removes what the
// destination left in the customer's account but its warehouse tables.
func (s *Server) DeleteDestination(ctx context.Context, request api.DeleteDestinationRequestObject) (api.DeleteDestinationResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.DeleteDestination403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.DeleteDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case request.Params.Confirm != request.Destination:
		return api.DeleteDestination400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("confirm",
			"Type the destination's name to delete it."))}, nil
	}
	destination, p, err := s.existingDestination(ctx, caller, request.Destination)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.DeleteDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	}
	names, err := snowflake.NamesFor(destination.Name, destination.Spec.ID)
	if err != nil {
		return nil, err
	}
	cleanup, err := snowflake.CleanupSQL(names, placeOf(destination))
	if err != nil {
		return nil, err
	}
	if err := s.destinations.Delete(ctx, destination); err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "destination deleted", "destination", destination.Name)
	return api.DeleteDestination200JSONResponse{Cleanup: toAPIDestinationSQL(cleanup)}, nil
}

// CheckDestination implements api.StrictServerInterface: it asks the
// destination controller to check the account again, as the console cannot
// sign in to it: only the controller and the sink read the key.
func (s *Server) CheckDestination(ctx context.Context, request api.CheckDestinationRequestObject) (api.CheckDestinationResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.CheckDestination403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.CheckDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	destination, p, err := s.existingDestination(ctx, caller, request.Destination)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.CheckDestination404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	case destination.DeletionTimestamp != nil:
		return api.CheckDestination409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(destinationDeleting)}, nil
	}
	if why := notChecked(destination); why != "" {
		return api.CheckDestination409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(http.StatusConflict,
			"The destination is not checked", why))}, nil
	}
	if _, err := s.destinations.RequestChecks(ctx, destination); err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "destination checks requested", "destination", destination.Name)
	return api.CheckDestination202JSONResponse(s.toAPIDestination(ctx, destination, s.caughtUp(ctx, caller.id()))), nil
}

// notChecked says why the destination controller does not check a
// destination's account, or nothing if it does.
func notChecked(destination *v1alpha1.SnowflakeDestination) string {
	if destination.Spec.State == v1alpha1.StateStopped {
		// The warehouse's check resumes the warehouse, which a stopped
		// destination leaves alone.
		return "A stopped destination is not checked; run it, and its checks run then."
	}
	ready := meta.FindStatusCondition(destination.Status.Conditions, v1alpha1.ConditionReady)
	if ready != nil && (ready.Reason == v1alpha1.DestinationReasonRefused || ready.Reason == v1alpha1.DestinationReasonWaitingForSource) {
		return ready.Message
	}
	return ""
}

func placeOf(destination *v1alpha1.SnowflakeDestination) snowflake.Place {
	return snowflake.Place{Database: destination.Spec.Database, Schema: destination.Spec.Schema, Warehouse: destination.Spec.Warehouse}
}

func toAPIDestinationSQL(script snowflake.Script) api.DestinationSQL {
	return api.DestinationSQL{Steps: append([]string{}, script.Steps...), Sql: script.SQL}
}

// egressPrefixes are egress addresses as a destination's network policy
// takes them.
func egressPrefixes(egress []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(egress))
	for _, address := range egress {
		if prefix, err := netip.ParsePrefix(address); err == nil {
			prefixes = append(prefixes, prefix)
			continue
		}
		addr, err := netip.ParseAddr(address)
		if err != nil {
			return nil, fmt.Errorf("the egress address %q: %w", address, err)
		}
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}

// caughtUp returns when each table of the customer's destinations last
// caught up, by destination and table, as the sink reports it to the
// metrics store; none when the store cannot say, as a destination's page
// is no less useful without it.
func (s *Server) caughtUp(ctx context.Context, customerID string) map[string]time.Time {
	if s.metrics == nil {
		return nil
	}
	series, err := s.metrics.Instant(ctx, customerID, metrics.SinkCaughtUp, metrics.Filter{}, time.Now())
	if err != nil {
		s.logger.WarnContext(ctx, "could not read when destinations' tables caught up", "customer", customerID, "error", err.Error())
		return nil
	}
	caughtUp := map[string]time.Time{}
	for _, one := range series {
		if len(one.Points) > 0 && one.Points[len(one.Points)-1].Value > 0 {
			seconds := one.Points[len(one.Points)-1].Value
			caughtUp[one.Labels["destination"]+"/"+one.Labels["table"]] = time.Unix(0, int64(seconds*1e9)).UTC()
		}
	}
	return caughtUp
}

// toAPIDestination describes a destination for the API, with the setup SQL
// once its key is there, and when each table caught up, by destination and
// table.
func (s *Server) toAPIDestination(ctx context.Context, destination *v1alpha1.SnowflakeDestination, caughtUp map[string]time.Time) api.Destination {
	names, _ := snowflake.NamesFor(destination.Name, destination.Spec.ID)
	spec, status := destination.Spec, destination.Status
	out := api.Destination{
		Name: destination.Name, Id: spec.ID, Source: spec.Source, Account: spec.Account,
		Database: spec.Database, Schema: spec.Schema, Warehouse: spec.Warehouse, User: names.User, Role: names.Role,
		Deletes:         api.DestinationDeletes(cmp.Or(spec.Deletes, v1alpha1.DeletesMark)),
		IntervalSeconds: cmp.Or(spec.IntervalSeconds, int32(snowflake.DefaultIntervalSeconds)),
		State:           api.DestinationState(cmp.Or(spec.State, v1alpha1.StateRunning)),
		Phase:           cmp.Or(status.Phase, v1alpha1.PhasePending), Reason: v1alpha1.PhasePending,
		Message: "Waiting for the destination controller.", CreatedAt: destination.CreationTimestamp.UTC(),
		Tables: make([]api.DestinationTableStatus, 0, len(spec.Tables)),
	}
	if ready := meta.FindStatusCondition(status.Conditions, v1alpha1.ConditionReady); ready != nil {
		out.Ready = ready.Status == metav1.ConditionTrue && ready.ObservedGeneration >= destination.Generation
		out.Reason, out.Message = ready.Reason, ready.Message
	}
	if destination.DeletionTimestamp != nil {
		out.Deleting = ptr.To(true)
		out.Ready = false
	}
	// The spec's tables, with the status's progress where it has them.
	for _, t := range spec.Tables {
		table := api.DestinationTableStatus{Schema: t.Schema, Name: t.Name, State: api.DestinationTableStatusState(v1alpha1.TablePending)}
		if i := slices.IndexFunc(status.Tables, func(s v1alpha1.DestinationTableStatus) bool { return s.Schema == t.Schema && s.Name == t.Name }); i >= 0 {
			progress := status.Tables[i]
			table.State, table.RowsMerged = api.DestinationTableStatusState(progress.State), progress.RowsMerged
			if progress.WarehouseTable != "" {
				table.WarehouseTable = ptr.To(progress.WarehouseTable)
			}
			if progress.LatestChangeAt != nil {
				table.LatestChangeAt = ptr.To(progress.LatestChangeAt.UTC())
			}
			if progress.Message != "" {
				table.Message = ptr.To(progress.Message)
			}
		} else {
			table.WarehouseTable = ptr.To(snowflake.WarehouseName(t.Name))
		}
		// What an earlier destination of the name reported is not this one's.
		if at, ok := caughtUp[destination.Name+"/"+t.Schema+"."+t.Name]; ok && !at.Before(destination.CreationTimestamp.Time) {
			table.CaughtUpAt = ptr.To(at.Truncate(time.Second))
		}
		out.Tables = append(out.Tables, table)
	}
	checks := status.Checks
	if checks != nil {
		out.Checks = &api.DestinationChecks{
			Ok:        checks.FailingSince == nil && checks.Generation == destination.Generation,
			CheckedAt: checks.CheckedAt.UTC(), Results: make([]api.CheckResult, 0, len(checks.Results)),
		}
		for _, r := range checks.Results {
			out.Checks.Results = append(out.Checks.Results, api.CheckResult{Check: r.Check, Status: api.CheckResultStatus(r.Status), Message: r.Message})
		}
	}
	requested := destination.Annotations[v1alpha1.CheckRequestAnnotation]
	out.Checking = destination.DeletionTimestamp == nil && notChecked(destination) == "" &&
		(checks == nil || checks.Generation != destination.Generation || requested != "" && requested != checks.RequestedAt)
	out.Setup, out.SetupMessage = s.setupSQL(ctx, destination, names)
	if status.PublicKey != "" {
		out.PublicKey = ptr.To(status.PublicKey)
	}
	return out
}

// setupSQL is the SQL that lets the destination in, or why there is none
// yet.
func (s *Server) setupSQL(ctx context.Context, destination *v1alpha1.SnowflakeDestination, names snowflake.Names) (*api.DestinationSQL, *string) {
	if destination.Status.PublicKey == "" {
		return nil, ptr.To("Waiting for the destination's key, which Changeport makes in the cluster in a few seconds.")
	}
	unavailable := ptr.To("Changeport does not know the addresses it signs in from, which the SQL allows; ask Changeport's support.")
	if len(s.egressNetworks) == 0 {
		// New logged why, once.
		return nil, unavailable
	}
	key, err := snowflake.ParsePublicKey(destination.Status.PublicKey)
	if err == nil {
		var script snowflake.Script
		if script, err = snowflake.SetupSQL(names, placeOf(destination), key, s.egressNetworks); err == nil {
			sql := toAPIDestinationSQL(script)
			return &sql, nil
		}
	}
	s.logger.ErrorContext(ctx, "could not write a destination's setup SQL", "destination", destination.Name, "error", err)
	return nil, unavailable
}
