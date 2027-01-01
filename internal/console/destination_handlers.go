package console

import (
	"cmp"
	"context"
	"encoding/json"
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
	"github.com/ReneP92/changeport/internal/delivery"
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
	options.Streaming.CreditsPerMonth = snowflake.StreamingCreditsPerMonth
	for _, pace := range snowflake.Paces {
		options.Paces = append(options.Paces, api.Pace{IntervalSeconds: pace.IntervalSeconds, Label: pace.Label, CreditsPerMonth: float32(pace.CreditsPerMonth)})
	}
	return options, nil
}

// ListDestinationTables implements api.StrictServerInterface: the table
// picker, each of the source's tables or topics with its warehouse table and
// why it cannot land, if it cannot.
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
	source, err := s.destinationSourceNamed(ctx, caller.id(), request.Params.Source)
	if err != nil {
		return nil, err
	}
	if source == nil {
		return api.ListDestinationTables400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("source",
			fmt.Sprintf("There is no source %s.", request.Params.Source)))}, nil
	}
	list := api.ListDestinationTables200JSONResponse{Tables: []api.DestinationTable{}}
	all := snowflake.TableNames(source.tables)
	for _, t := range source.tables {
		// A table alone, as a destination of it would have it: tables
		// that would share a warehouse table may still land apart.
		name := snowflake.TableNames([]cdc.Table{t})[0]
		table := api.DestinationTable{Schema: t.Schema, Name: t.Name, WarehouseTable: name.Name, Available: name.Problem == ""}
		switch {
		case name.Problem != "":
			table.Reason = ptr.To(capitalizeFirst(name.Problem) + ".")
		case !source.writes(t):
			table.Available = false
			table.Reason = ptr.To("It has not joined the source yet; the source's page says why.")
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
	view := s.destinationView(ctx, caller.id())
	list := api.ListDestinations200JSONResponse{Destinations: make([]api.Destination, 0, len(destinations))}
	for i := range destinations {
		list.Destinations = append(list.Destinations, s.toAPIDestination(ctx, &destinations[i], view))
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
	return api.GetDestination200JSONResponse(s.toAPIDestination(ctx, destination, s.destinationView(ctx, caller.id()))), nil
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

var invalidPace = invalidDestination("intervalSeconds", "Choose one of the paces, from every 5 minutes to once a day.")

var invalidMode = invalidDestination("mode", "Choose Batch or Streaming.")

// destinationTablesProblem says what stops a destination of the source
// from delivering the tables or topics into its place, if anything, as the
// destination controller would refuse it or them, in its words: tables the
// source does not sync or topics it does not write, whose warehouse tables
// collide or are Changeport's, an older destination of the source into the
// schema, or a warehouse table another destination into the schema has the
// stronger claim on. A topic yet to join its source may stay, as it lands
// once it does, but not be added.
func (s *Server) destinationTablesProblem(ctx context.Context, caller *customerContext, destination *v1alpha1.SnowflakeDestination, source *destinationSource, tables []cdc.Table) (*api.Problem, error) {
	field, noun := "tables", "table"
	if source.custom {
		field, noun = "topics", "topic"
	}
	switch {
	case len(tables) == 0:
		p := invalidDestination(field, fmt.Sprintf("Choose at least one %s.", noun))
		return &p, nil
	case len(tables) > snowflake.MaxTables:
		p := invalidDestination(field, fmt.Sprintf("Choose at most %d %ss; deliver the others in another destination.", snowflake.MaxTables, noun))
		return &p, nil
	}
	delivered := deliveredTables(destination)
	for i, t := range tables {
		if slices.Contains(tables[:i], t) {
			p := invalidDestination(field, fmt.Sprintf("Choose each %s once; %s is there twice.", noun, t))
			return &p, nil
		}
		var why string
		switch {
		case !source.has(t) && source.custom:
			why = fmt.Sprintf("%s: the source %s does not write it; add it to the source first.", t, source.name)
		case !source.has(t):
			why = fmt.Sprintf("%s: the source %s does not sync it; add it to the source first.", t, source.name)
		case !source.writes(t) && !slices.Contains(delivered, t):
			why = fmt.Sprintf("%s: it has not joined the source %s yet; the source's page says why.", t, source.name)
		}
		if why != "" {
			p := invalidDestination(field, why)
			return &p, nil
		}
	}
	names := snowflake.TableNames(tables)
	for _, name := range names {
		if name.Problem != "" {
			p := invalidDestination(field, fmt.Sprintf("%s: %s.", name.Table, name.Problem))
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
		if other.SourceName() == source.name && other.Custom() == source.custom && older {
			p := problem(http.StatusConflict, "The schema has a destination of the source",
				fmt.Sprintf("The destination %s already delivers the source %s into %s.%s. Add the %ss to it, or deliver them to another schema.",
					other.Name, source.name, d.Database, d.Schema, noun))
			return &p, nil
		}
		theirs := snowflake.TableNames(deliveredTables(other))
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
	if status, ok := statusOf(destination, table); ok {
		return status.State
	}
	return v1alpha1.TablePending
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
	source, err := s.destinationSourceNamed(ctx, caller.id(), body.Source)
	switch {
	case err != nil:
		return nil, err
	case source == nil:
		return answer(invalidDestination("source", fmt.Sprintf("There is no source %s.", body.Source)))
	case source.deleting:
		return answer(problem(http.StatusConflict, "The source is being deleted", fmt.Sprintf("The source %s is being deleted, so nothing can deliver it.", source.name)))
	}
	tables, p := requestedTables(source, body.Tables, body.Topics, true)
	if p != nil {
		return answer(*p)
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
	mode := ptr.Deref(body.Mode, api.DestinationModeBatch)
	if !mode.Valid() {
		return answer(invalidMode)
	}
	destination := &v1alpha1.SnowflakeDestination{
		ObjectMeta: metav1.ObjectMeta{Name: body.Name},
		Spec: v1alpha1.SnowflakeDestinationSpec{
			ID: snowflake.NewID(), Account: account,
			Database: place.Database, Schema: place.Schema, Warehouse: place.Warehouse,
			Deletes: v1alpha1.DeletesMark, Mode: string(mode), IntervalSeconds: interval, State: v1alpha1.StateRunning,
		},
	}
	if p, err := s.destinationTablesProblem(ctx, caller, destination, source, tables); err != nil {
		return nil, err
	} else if p != nil {
		return answer(*p)
	}
	setDelivered(destination, source, tables)
	if err := s.destinations.Create(ctx, caller.id(), destination); errors.Is(err, ErrDestinationExists) {
		return answer(invalidDestination("name", fmt.Sprintf("A destination named %s exists.", body.Name)))
	} else if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "destination created", "destination", destination.Name, "source", source.name,
		"source_kind", source.kind(), "account", account, "database", place.Database, "schema", place.Schema, "warehouse", place.Warehouse,
		"tables", len(tables), "mode", string(mode), "interval_seconds", interval)
	return api.CreateDestination201JSONResponse(s.toAPIDestination(ctx, s.withKey(ctx, caller, destination), destinationView{})), nil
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

// requestedTables are the tables or topics a request asks a destination of
// the source to deliver, or the problem with them: a Postgres source's
// destination delivers tables, and a custom source's topics. A change asks
// for neither when it changes something else.
func requestedTables(source *destinationSource, tables *[]api.TableRef, topics *[]string, required bool) ([]cdc.Table, *api.Problem) {
	refuse := func(field, detail string) ([]cdc.Table, *api.Problem) {
		p := invalidDestination(field, detail)
		return nil, &p
	}
	switch {
	case source.custom && tables != nil:
		return refuse("tables", fmt.Sprintf("The source %s is a custom source, whose destinations deliver topics, not tables.", source.name))
	case !source.custom && topics != nil:
		return refuse("topics", fmt.Sprintf("The source %s is a Postgres source, whose destinations deliver tables, not topics.", source.name))
	case source.custom && topics != nil:
		out := make([]cdc.Table, len(*topics))
		for i, topic := range *topics {
			out[i] = cdc.Table{Name: topic}
		}
		return out, nil
	case tables != nil:
		out := toTables(tables)
		if slices.ContainsFunc(out, func(t cdc.Table) bool { return t.Schema == "" }) {
			return refuse("tables", "Name each table with its schema, such as public.orders.")
		}
		return out, nil
	case required && source.custom:
		return refuse("topics", "Choose at least one topic.")
	case required:
		return refuse("tables", "Choose at least one table.")
	}
	return nil, nil
}

// setDelivered sets the source a destination delivers, and its tables or
// topics.
func setDelivered(destination *v1alpha1.SnowflakeDestination, source *destinationSource, tables []cdc.Table) {
	if !source.custom {
		destination.Spec.Source, destination.Spec.Tables = source.name, toSpecTables(tables)
		return
	}
	destination.Spec.CustomSource, destination.Spec.Topics = source.name, make([]string, len(tables))
	for i, t := range tables {
		destination.Spec.Topics[i] = t.Name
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
		return api.ChangeDestination200JSONResponse(s.toAPIDestination(ctx, destination, s.destinationView(ctx, caller.id()))), nil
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
	if body.Tables != nil || body.Topics != nil {
		source, err := s.sourceOf(ctx, caller.id(), destination)
		switch {
		case err != nil:
			return nil, nil, nil, err
		case source == nil:
			p := problem(http.StatusConflict, "The source is gone", fmt.Sprintf("The source %s does not exist, so what the destination delivers cannot change.", destination.SourceName()))
			return nil, nil, &p, nil
		}
		tables, p := requestedTables(source, body.Tables, body.Topics, false)
		if p != nil {
			return nil, nil, p, nil
		}
		if p, err := s.destinationTablesProblem(ctx, caller, destination, source, tables); err != nil || p != nil {
			return nil, nil, p, err
		}
		setDelivered(destination, source, tables)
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
	if body.Mode != nil {
		if !body.Mode.Valid() {
			return nil, nil, &invalidMode, nil
		}
		destination.Spec.Mode = string(*body.Mode)
		changes = append(changes, "mode", destination.Spec.Mode)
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
	var tables []string
	for _, name := range snowflake.TableNames(deliveredTables(destination)) {
		tables = append(tables, name.Name)
	}
	cleanup, err := snowflake.CleanupSQL(names, placeOf(destination), tables)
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
	return api.CheckDestination202JSONResponse(s.toAPIDestination(ctx, destination, s.destinationView(ctx, caller.id()))), nil
}

// ResyncDestinationTable implements api.StrictServerInterface: it asks the
// destination's sink to resync a table (docs/snowflake.md, Resyncing a
// table).
func (s *Server) ResyncDestinationTable(ctx context.Context, request api.ResyncDestinationTableRequestObject) (api.ResyncDestinationTableResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.ResyncDestinationTable403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.ResyncDestinationTable404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	destination, p, err := s.existingDestination(ctx, caller, request.Destination)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.ResyncDestinationTable404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	}
	view := s.destinationView(ctx, caller.id())
	table := cdc.Table{Schema: request.Body.Schema, Name: request.Body.Name}
	switch status, why := resyncRefused(destination, view.source(destination), table); status {
	case http.StatusBadRequest:
		p := problem(status, "The table cannot be resynced", why)
		p.Field = ptr.To("name")
		return api.ResyncDestinationTable400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	case http.StatusConflict:
		return api.ResyncDestinationTable409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(status, "The destination does not resync tables now", why))}, nil
	}
	requested, err := s.destinations.RequestResync(ctx, destination, table)
	if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "table resync requested", "destination", destination.Name, "table", table.String(), "request", requested)
	return api.ResyncDestinationTable202JSONResponse(s.toAPIDestination(ctx, destination, view)), nil
}

// CheckDestinationTableRows implements api.StrictServerInterface: it asks
// the destination's sink to count a table's rows now (docs/snowflake.md, Row
// counts).
func (s *Server) CheckDestinationTableRows(ctx context.Context, request api.CheckDestinationTableRowsRequestObject) (api.CheckDestinationTableRowsResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.CheckDestinationTableRows403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.CheckDestinationTableRows404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	destination, p, err := s.existingDestination(ctx, caller, request.Destination)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.CheckDestinationTableRows404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	}
	view := s.destinationView(ctx, caller.id())
	table := cdc.Table{Schema: request.Body.Schema, Name: request.Body.Name}
	switch status, why := rowCheckRefused(destination, view.source(destination), table); status {
	case http.StatusBadRequest:
		p := problem(status, "The table's rows cannot be counted", why)
		p.Field = ptr.To("name")
		return api.CheckDestinationTableRows400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	case http.StatusConflict:
		return api.CheckDestinationTableRows409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(problem(status, "The table's rows are not counted now", why))}, nil
	}
	requested, err := s.destinations.RequestRowCheck(ctx, destination, table)
	if err != nil {
		return nil, err
	}
	s.audit(ctx, caller.principal, caller.id(), "table row check requested", "destination", destination.Name, "table", table.String(), "request", requested)
	return api.CheckDestinationTableRows202JSONResponse(s.toAPIDestination(ctx, destination, view)), nil
}

// SkipDestinationMessage implements api.StrictServerInterface: it records
// the skip of the message a custom source's topic stopped its table at,
// which the sink passes over from then on, so that the table resumes
// (docs/snowflake.md, Messages that break the rules).
func (s *Server) SkipDestinationMessage(ctx context.Context, request api.SkipDestinationMessageRequestObject) (api.SkipDestinationMessageResponseObject, error) {
	caller, refused, err := s.destinationCaller(ctx, true)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.SkipDestinationMessage403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.SkipDestinationMessage404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case request.Body == nil:
		return api.SkipDestinationMessage400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(invalidDestination("topic", "Name the message to skip."))}, nil
	}
	answer := func(p api.Problem) (api.SkipDestinationMessageResponseObject, error) {
		switch p.Status {
		case http.StatusNotFound:
			return api.SkipDestinationMessage404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(p)}, nil
		case http.StatusConflict:
			return api.SkipDestinationMessage409JSONResponse{ConflictJSONResponse: api.ConflictJSONResponse(p)}, nil
		}
		return api.SkipDestinationMessage400JSONResponse{BadRequestJSONResponse: api.BadRequestJSONResponse(p)}, nil
	}
	body := *request.Body
	// As a change, a skip that finds the destination changed meanwhile,
	// such as by its sink's progress, is made again on it as it then is.
	for attempt := 1; ; attempt++ {
		destination, p, err := s.existingDestination(ctx, caller, request.Destination)
		switch {
		case err != nil:
			return nil, err
		case p != nil:
			return answer(*p)
		}
		source, err := s.sourceOf(ctx, caller.id(), destination)
		if err != nil {
			return nil, err
		}
		place, p := skipRefused(destination, source, body)
		if p != nil {
			return answer(*p)
		}
		destination.Spec.Skips = withSkip(destination, source, place)
		err = s.destinations.Update(ctx, destination)
		if errors.Is(err, ErrDestinationChanged) && attempt < changeAttempts {
			continue
		}
		if errors.Is(err, ErrDestinationChanged) {
			return answer(problem(http.StatusConflict, "The destination changed meanwhile", "Look at it again, and skip the message then."))
		} else if err != nil {
			return nil, err
		}
		s.audit(ctx, caller.principal, caller.id(), "message skipped", "destination", destination.Name, "topic", place.Topic,
			"topic_id", place.TopicID, "partition", place.Partition, "offset", place.Offset)
		return api.SkipDestinationMessage200JSONResponse(s.toAPIDestination(ctx, destination, s.destinationView(ctx, caller.id()))), nil
	}
}

// skipRefused returns the place of the message to skip, the one the
// topic's table stopped at or its resync's copy waits at, or the problem
// why it cannot be skipped.
func skipRefused(destination *v1alpha1.SnowflakeDestination, source *destinationSource, body api.MessageSkip) (v1alpha1.MessagePlace, *api.Problem) {
	refuse := func(status int, title, detail string) (v1alpha1.MessagePlace, *api.Problem) {
		p := problem(status, title, detail)
		return v1alpha1.MessagePlace{}, &p
	}
	switch {
	case destination.DeletionTimestamp != nil:
		p := destinationDeleting
		return v1alpha1.MessagePlace{}, &p
	case !destination.Custom():
		return refuse(http.StatusBadRequest, "The message cannot be skipped", "Only a custom source's topics skip messages; a Postgres source's tables resync instead.")
	case !slices.Contains(destination.Spec.Topics, body.Topic):
		return refuse(http.StatusBadRequest, "The message cannot be skipped", fmt.Sprintf("The destination does not deliver topic %s.", body.Topic))
	}
	waits := stops(destination, cdc.Table{Name: body.Topic})
	i := slices.IndexFunc(waits, func(at *v1alpha1.MessagePlace) bool {
		return at.Partition == body.Partition && at.Offset == body.Offset
	})
	if i < 0 {
		return refuse(http.StatusConflict, "The table does not stop at that message",
			fmt.Sprintf("Topic %s's table does not stop at partition %d, offset %d now. Look at it again.", body.Topic, body.Partition, body.Offset))
	}
	at := *waits[i]
	if !slices.Contains(destination.Spec.Skips, at) && len(withSkip(destination, source, at)) > maxSkips {
		return refuse(http.StatusConflict, "The destination skipped too many messages",
			fmt.Sprintf("The destination has skipped %d messages, the most it keeps. Fix what writes topic %s, then deliver it from another destination.", maxSkips, body.Topic))
	}
	return at, nil
}

// stops are the messages a table waits at: the one it stopped at, and the
// one its resync's copy waits at, as the API shows them.
func stops(destination *v1alpha1.SnowflakeDestination, table cdc.Table) []*v1alpha1.MessagePlace {
	status, _ := statusOf(destination, table)
	var at []*v1alpha1.MessagePlace
	if status.State == v1alpha1.TableStopped && status.StoppedAt != nil {
		at = append(at, status.StoppedAt)
	}
	if r := toAPIResync(destination, nil, table); r != nil && r.StoppedAt != nil {
		at = append(at, status.Resync.StoppedAt)
	}
	return at
}

// maxSkips is the most skips a destination keeps, as its CRD allows.
const maxSkips = 1000

// withSkip is the destination's skips with the place's, each once, keeping
// those of the topics it delivers or its source still writes: a topic that
// left its source goes on from where its table was, or, written meanwhile,
// lands only what was written after it joined again (docs/snowflake.md,
// Custom sources' topics), past them.
func withSkip(destination *v1alpha1.SnowflakeDestination, source *destinationSource, place v1alpha1.MessagePlace) []v1alpha1.MessagePlace {
	var skips []v1alpha1.MessagePlace
	for _, skip := range destination.Spec.Skips {
		kept := source == nil || slices.Contains(destination.Spec.Topics, skip.Topic) || source.has(cdc.Table{Name: skip.Topic})
		if kept && skip != place {
			skips = append(skips, skip)
		}
	}
	return append(skips, place)
}

// skippable reports whether an admin may skip a message the table waits at.
func skippable(destination *v1alpha1.SnowflakeDestination, source *destinationSource, table cdc.Table) bool {
	for _, at := range stops(destination, table) {
		if _, p := skipRefused(destination, source, api.MessageSkip{Topic: table.Name, Partition: at.Partition, Offset: at.Offset}); p == nil {
			return true
		}
	}
	return false
}

// resyncRefused says why a destination's table cannot be resynced now, with
// the status that answers, or nothing if it can. A table refused as it
// missed changes can, once its source syncs it again: a resync puts it
// right.
func resyncRefused(destination *v1alpha1.SnowflakeDestination, source *destinationSource, table cdc.Table) (int, string) {
	if destination.DeletionTimestamp != nil {
		return http.StatusConflict, "The destination is being deleted."
	}
	if destination.Spec.State == v1alpha1.StateStopped {
		return http.StatusConflict, "A stopped destination does not resync its tables; run it first."
	}
	if ready := meta.FindStatusCondition(destination.Status.Conditions, v1alpha1.ConditionReady); ready != nil &&
		(ready.Reason == v1alpha1.DestinationReasonRefused || ready.Reason == v1alpha1.DestinationReasonWaitingForSource) {
		return http.StatusConflict, ready.Message
	}
	if !slices.Contains(deliveredTables(destination), table) {
		return http.StatusBadRequest, fmt.Sprintf("The destination does not deliver the %s.", snowflake.Noun(table))
	}
	if source == nil {
		return http.StatusBadRequest, fmt.Sprintf("The source %s does not exist.", destination.SourceName())
	}
	if why := source.missing(table); why != "" {
		return http.StatusBadRequest, why
	}
	if t, ok := statusOf(destination, table); ok && t.State == v1alpha1.TableRefused && t.MissedChangesSince == nil {
		return http.StatusBadRequest, "The table is refused: " + t.Message
	}
	return 0, ""
}

// rowCheckRefused says why a destination's table's rows cannot be counted
// now, with the status that answers, or nothing if they can: what the sink
// would find, before it is asked.
func rowCheckRefused(destination *v1alpha1.SnowflakeDestination, source *destinationSource, table cdc.Table) (int, string) {
	switch {
	case destination.DeletionTimestamp != nil:
		return http.StatusConflict, "The destination is being deleted."
	case destination.Custom():
		return http.StatusBadRequest, "A custom source has no database whose rows Changeport could count."
	case !slices.Contains(deliveredTables(destination), table):
		return http.StatusBadRequest, fmt.Sprintf("The destination does not deliver the table %s.", table)
	case destination.Spec.State == v1alpha1.StateStopped:
		return http.StatusConflict, "A stopped destination does not count its tables' rows; run it first."
	case source == nil:
		return http.StatusBadRequest, fmt.Sprintf("The source %s does not exist.", destination.SourceName())
	}
	if why := source.missing(table); why != "" {
		return http.StatusBadRequest, why
	}
	if source.postgres != nil && source.postgres.Spec.State == v1alpha1.StateStopped {
		return http.StatusConflict, fmt.Sprintf("The source %s is paused; resume it first.", source.name)
	}
	if !destination.Lands() {
		return http.StatusConflict, "The destination counts its tables' rows once it runs."
	}
	status, _ := statusOf(destination, table)
	resync := toAPIResync(destination, nil, table)
	switch {
	case status.State == v1alpha1.TableRefused, status.State == v1alpha1.TableStopped:
		return http.StatusConflict, fmt.Sprintf("The table is %s: %s", strings.ToLower(status.State), status.Message)
	case delivery.Loading(status, source.postgres, table):
		return http.StatusConflict, "The table is still being copied; its rows are counted once it is."
	case resync != nil && (resync.State == api.TableResyncStateRequested || resync.State == api.TableResyncStateCopying):
		return http.StatusConflict, "The table is being resynced; its rows are counted once it is."
	}
	return 0, ""
}

// toAPIRowCheck describes how a table's rows compare for the API, with the
// check asked for while the sink has not started it, unless it cannot.
func toAPIRowCheck(destination *v1alpha1.SnowflakeDestination, table cdc.Table, checkable bool) *api.TableRowCheck {
	if destination.Custom() {
		return nil
	}
	var check v1alpha1.TableRowCheck
	if status, ok := statusOf(destination, table); ok && status.RowCheck != nil {
		check = *status.RowCheck
	}
	out := &api.TableRowCheck{}
	if check.Running != "" {
		out.Running = ptr.To(api.TableRowCheckRunning(check.Running))
		if check.Percent > 0 {
			out.Percent = ptr.To(check.Percent)
		}
	} else if requested := requestOf(destination, v1alpha1.RowCheckRequestAnnotation, table); checkable && requested != "" && requested != check.RequestedAt {
		out.Running = ptr.To(api.TableRowCheckRunningRequested)
	}
	if check.NotChecked != "" {
		out.NotChecked = ptr.To(check.NotChecked)
	}
	if check.SavedTable != "" && check.FoundAt != nil {
		out.SavedTable, out.SavedUntil = ptr.To(check.SavedTable), ptr.To(check.FoundAt.Add(v1alpha1.RowCheckKeepsCopy).UTC())
	}
	if check.Result == "" || check.CheckedAt == nil {
		return out
	}
	out.Result, out.CheckedAt = ptr.To(api.TableRowCheckResult(check.Result)), ptr.To(check.CheckedAt.UTC())
	out.PostgresRows, out.SnowflakeRows = ptr.To(check.Postgres), ptr.To(check.Snowflake)
	if check.MatchedAt != nil {
		out.MatchedAt = ptr.To(check.MatchedAt.UTC())
	}
	if check.Known != 0 {
		out.KnownRows = ptr.To(check.Known)
		if check.KnownSince != nil {
			out.KnownSince = ptr.To(check.KnownSince.UTC())
		}
	}
	if check.Result != v1alpha1.RowCheckDiffers {
		return out
	}
	out.DifferenceRows = ptr.To(check.Difference())
	if len(check.Ranges) > 0 {
		ranges := make([]api.RowCheckRange, len(check.Ranges))
		for i, r := range check.Ranges {
			ranges[i] = api.RowCheckRange{PostgresRows: r.Postgres, SnowflakeRows: r.Snowflake}
			if r.After != "" {
				ranges[i].After = ptr.To(r.After)
			}
			if r.To != "" {
				ranges[i].To = ptr.To(r.To)
			}
		}
		out.Ranges = &ranges
	}
	return out
}

// requestOf is what was last asked for a table in an annotation of the
// destination's tables' requests.
func requestOf(destination *v1alpha1.SnowflakeDestination, annotation string, table cdc.Table) string {
	var requests map[string]string
	_ = json.Unmarshal([]byte(destination.Annotations[annotation]), &requests)
	return requests[table.String()]
}

// toAPIResync describes a table's latest resync for the API: the one the
// destination's sink reports, or Requested while the sink has not started
// the one asked for since; with the source's progress while it copies the
// table again for it.
func toAPIResync(destination *v1alpha1.SnowflakeDestination, source *v1alpha1.PostgresSource, table cdc.Table) *api.TableResync {
	var reported *v1alpha1.TableResync
	if status, ok := statusOf(destination, table); ok {
		reported = status.Resync
	}
	requested := requestOf(destination, v1alpha1.ResyncRequestAnnotation, table)
	if requested != "" && (reported == nil || reported.RequestedAt != requested) {
		out := &api.TableResync{State: api.TableResyncStateRequested, Message: ptr.To("Waiting for the destination's sink to start it.")}
		if at, err := time.Parse(time.RFC3339Nano, requested); err == nil {
			out.RequestedAt = ptr.To(at.UTC())
		}
		return out
	}
	if reported == nil {
		return nil
	}
	out := &api.TableResync{State: api.TableResyncState(reported.State), Automatic: reported.RequestedAt == v1alpha1.ResyncStart}
	if at, err := time.Parse(time.RFC3339Nano, reported.RequestedAt); err == nil {
		out.RequestedAt = ptr.To(at.UTC())
	}
	if reported.FinishedAt != nil {
		out.FinishedAt = ptr.To(reported.FinishedAt.UTC())
	}
	if reported.Message != "" {
		out.Message = ptr.To(reported.Message)
	}
	if at := reported.StoppedAt; at != nil && reported.State == v1alpha1.ResyncCopying {
		out.StoppedAt = &api.MessagePlace{Partition: at.Partition, Offset: at.Offset}
	}
	if reported.State == v1alpha1.ResyncCopying && source != nil {
		key := destination.Name + "/" + reported.Attempt
		if i := slices.IndexFunc(source.Status.Tables, func(t v1alpha1.TableStatus) bool {
			return t.Schema == table.Schema && t.Name == table.Name && slices.Contains(t.Resyncs, key)
		}); i >= 0 && source.Status.Tables[i].Snapshot != v1alpha1.SnapshotPending {
			scan := source.Status.Tables[i]
			out.RowsCopied, out.RowsEstimated = ptr.To(scan.RowsCopied), ptr.To(scan.RowsEstimated)
			// What follows the scan, which the sink says only at its next pass.
			if scan.Snapshot == v1alpha1.SnapshotDone {
				out.Message = ptr.To("The source copied the table; the copy catches up, then replaces the warehouse table's rows.")
			}
		}
	}
	return out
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

// destinationView is what a destination's description takes from beyond
// it: what its tables are judged by, and the customer's sources of either
// kind, by name.
type destinationView struct {
	delivery deliveryInputs
	sources  map[string]*destinationSource
}

// source is the destination's source, or nil if it is gone or could not
// be read.
func (v destinationView) source(destination *v1alpha1.SnowflakeDestination) *destinationSource {
	source := v.sources[destination.SourceName()]
	if source == nil || source.custom != destination.Custom() {
		return nil
	}
	return source
}

// destinationView reads what the descriptions of the customer's
// destinations take from beyond them; without what cannot be read, as a
// destination's page is no less useful without it.
func (s *Server) destinationView(ctx context.Context, customerID string) destinationView {
	view := destinationView{delivery: s.deliveryInputs(ctx, customerID)}
	sources, err := s.sources.List(ctx, customerID)
	if err != nil {
		s.logger.WarnContext(ctx, "could not read the sources of the destinations", "customer", customerID, "error", err.Error())
		return view
	}
	var custom []v1alpha1.CustomSource
	if s.customSources != nil {
		if custom, err = s.customSources.List(ctx, customerID); err != nil {
			s.logger.WarnContext(ctx, "could not read the custom sources of the destinations", "customer", customerID, "error", err.Error())
			return view
		}
	}
	view.sources = map[string]*destinationSource{}
	for i := range sources {
		view.sources[sources[i].Name] = postgresDestinationSource(&sources[i])
	}
	for i := range custom {
		view.sources[custom[i].Name] = customDestinationSource(&custom[i])
	}
	return view
}

// toAPIDestination describes a destination for the API, with the setup SQL
// once its key is there, whether each table has everything, and its resync.
func (s *Server) toAPIDestination(ctx context.Context, destination *v1alpha1.SnowflakeDestination, view destinationView) api.Destination {
	source := view.source(destination)
	var postgres *v1alpha1.PostgresSource
	if source != nil {
		postgres = source.postgres
	}
	kind := api.SourceKindPostgres
	if destination.Custom() {
		kind = api.SourceKindCustom
	}
	names, _ := snowflake.NamesFor(destination.Name, destination.Spec.ID)
	spec, status := destination.Spec, destination.Status
	delivered := deliveredTables(destination)
	out := api.Destination{
		Name: destination.Name, Id: spec.ID, Source: destination.SourceName(), SourceKind: kind, Account: spec.Account,
		Database: spec.Database, Schema: spec.Schema, Warehouse: spec.Warehouse, User: names.User, Role: names.Role,
		Deletes:         api.DestinationDeletes(cmp.Or(spec.Deletes, v1alpha1.DeletesMark)),
		Mode:            api.DestinationMode(cmp.Or(spec.Mode, v1alpha1.ModeBatch)),
		IntervalSeconds: cmp.Or(spec.IntervalSeconds, int32(snowflake.DefaultIntervalSeconds)),
		State:           api.DestinationState(cmp.Or(spec.State, v1alpha1.StateRunning)),
		Phase:           cmp.Or(status.Phase, v1alpha1.PhasePending), Reason: v1alpha1.PhasePending,
		Message: "Waiting for the destination controller.", CreatedAt: destination.CreationTimestamp.UTC(),
		Tables: make([]api.DestinationTableStatus, 0, len(delivered)),
	}
	if ready := meta.FindStatusCondition(status.Conditions, v1alpha1.ConditionReady); ready != nil {
		out.Ready = ready.Status == metav1.ConditionTrue && ready.ObservedGeneration >= destination.Generation
		out.Reason, out.Message = ready.Reason, ready.Message
	}
	if destination.DeletionTimestamp != nil {
		out.Deleting = ptr.To(true)
		out.Ready = false
	}
	// The spec's tables or topics, with the status's progress where it has
	// them.
	for _, t := range delivered {
		table := api.DestinationTableStatus{Schema: t.Schema, Name: t.Name, State: api.DestinationTableStatusState(v1alpha1.TablePending)}
		if progress, ok := statusOf(destination, t); ok {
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
			if at := progress.StoppedAt; at != nil && progress.State == v1alpha1.TableStopped {
				table.StoppedAt = &api.MessagePlace{Partition: at.Partition, Offset: at.Offset}
			}
		} else {
			table.WarehouseTable = ptr.To(snowflake.TableWarehouseName(t))
		}
		table.Delivery = view.delivery.table(destination, postgres, t)
		_, refusal := resyncRefused(destination, source, t)
		table.Resyncable = refusal == ""
		table.Skippable = skippable(destination, source, t)
		table.Resync = toAPIResync(destination, postgres, t)
		_, refusal = rowCheckRefused(destination, source, t)
		table.Checkable = refusal == ""
		table.RowCheck = toAPIRowCheck(destination, t, table.Checkable)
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
