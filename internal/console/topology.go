package console

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/clusters"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/snowflake"
	"github.com/ReneP92/changeport/internal/topics"
)

// unreported is how much of a topic's bytes in no producer may report
// before the map shows clients without telemetry writing it: a share of the
// topic's traffic, and a floor, as producers' and brokers' counts differ a
// little in time and in what they count.
const (
	unreportedShare = 0.1
	unreportedFloor = 100.0
)

// GetTopology implements api.StrictServerInterface: the producers, topics
// and consumer groups of the customer's cluster and how data flows between
// them now (docs/console.md). Producers come from what they report of
// themselves (KIP-714); consumer groups from their committed offsets and
// members; traffic no producer reports is the topic's unreported bytes in.
// The platform's own clients, topics and groups are left out.
func (s *Server) GetTopology(ctx context.Context, _ api.GetTopologyRequestObject) (api.GetTopologyResponseObject, error) {
	customer, _, refused, err := s.customerOf(ctx)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && refused.Status == http.StatusNotFound:
		return api.GetTopology404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetTopology403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	}
	settings, err := s.clusters.Topics(ctx, customer.Name)
	if errors.Is(err, clusters.ErrNotReady) {
		return api.GetTopology409JSONResponse{NotReadyJSONResponse: api.NotReadyJSONResponse(notReadyYet)}, nil
	}
	if err != nil {
		return nil, err
	}
	groups, err := s.clusters.ConsumerGroups(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	sources, sourceList, err := s.sourceTopics(ctx, customer.Name)
	if err != nil {
		return nil, err
	}
	var destinations []v1alpha1.SnowflakeDestination
	if s.destinations != nil {
		if destinations, err = s.destinations.List(ctx, customer.Name); err != nil {
			return nil, err
		}
	}
	thresholds := v1alpha1.DefaultAlertSettings
	if s.alertSettings != nil {
		stored, err := s.alertSettings.Get(ctx, customer.Name)
		if err != nil {
			return nil, err
		}
		if stored != nil {
			thresholds = stored.Spec
		}
	}
	now := time.Now()
	values := map[metrics.Query][]metrics.Series{}
	queries := []metrics.Query{
		metrics.BytesIn, metrics.BytesOut, metrics.ProducerBytes, metrics.ConsumerBytes, metrics.LagSeconds, metrics.LagMessages, metrics.LagCapped,
	}
	if len(sourceList) > 0 {
		queries = append(queries, metrics.MessagesIn, metrics.SourceBehind, metrics.SinkCaughtUp, metrics.SinkLandingSince)
	}
	for _, q := range queries {
		if values[q], err = s.metrics.Instant(ctx, customer.Name, q, metrics.Filter{}, now); err != nil {
			return nil, err
		}
	}
	merged, err := s.mergedRates(ctx, customer.Name, destinations, now)
	if err != nil {
		return nil, err
	}
	topology := buildTopology(settings, groups, sources, values)
	topology.Pipelines = buildPipelines(pipelineInputs{
		sources: sourceList, destinations: destinations, thresholds: thresholds, values: values, merged: merged, now: now,
	})
	health := s.healthLevels(ctx, customer.Name)
	for i := range topology.Topics {
		topology.Topics[i].Health = health.topic(topology.Topics[i].Name)
	}
	for i := range topology.Groups {
		topology.Groups[i].Health = health.group(topology.Groups[i].Name)
	}
	return api.GetTopology200JSONResponse(topology), nil
}

// value is a series' one value.
func value(series metrics.Series) float64 {
	if len(series.Points) == 0 {
		return 0
	}
	return series.Points[0].Value
}

// buildTopology puts the cluster's topics, its groups' members and the
// metrics together, with the sources that write each topic: a Postgres
// source's topic is its own, and a producer that connects as a custom
// source's user is that source's.
func buildTopology(settings []TopicSettings, described []ConsumerGroup, owners map[string][]api.TopicSource, values map[metrics.Query][]metrics.Series) api.Topology {
	sources := postgresTopics(owners)
	custom := map[string]string{}
	for _, owned := range owners {
		for _, source := range owned {
			if source.Kind == api.SourceKindCustom {
				custom["User:"+provisioning.CustomSourceUser(source.Name)] = source.Name
			}
		}
	}
	out := api.Topology{
		Producers: []api.TopologyProducer{}, Topics: []api.TopologyTopic{}, Groups: []api.TopologyGroup{},
		Writes: []api.TopologyWrite{}, Reads: []api.TopologyRead{}, Pipelines: []api.TopologyPipeline{},
	}
	byTopic := map[string]*api.TopologyTopic{}
	for _, t := range settings {
		if topics.Reserved(t.Name) {
			continue
		}
		topic := api.TopologyTopic{Name: t.Name}
		if source, ok := sources[t.Name]; ok {
			topic.Source = ptr.To(source)
		}
		out.Topics = append(out.Topics, topic)
	}
	for i := range out.Topics {
		byTopic[out.Topics[i].Name] = &out.Topics[i]
	}
	for _, series := range values[metrics.BytesIn] {
		if topic, ok := byTopic[series.Labels["topic"]]; ok {
			topic.BytesInPerSecond = float32(value(series))
		}
	}
	for _, series := range values[metrics.BytesOut] {
		if topic, ok := byTopic[series.Labels["topic"]]; ok {
			topic.BytesOutPerSecond = float32(value(series))
		}
	}

	// Producers, by Kafka user and client ID, and what each writes where.
	producers := map[string]*api.TopologyProducer{}
	reported := map[string]float64{}
	for _, series := range values[metrics.ProducerBytes] {
		topic, principal, clientID := series.Labels["topic"], series.Labels["principal"], series.Labels["client_id"]
		if _, ok := byTopic[topic]; !ok {
			continue
		}
		id := principal + "/" + clientID
		producer, ok := producers[id]
		if !ok {
			producer = &api.TopologyProducer{Id: id, ClientId: clientID, Principal: principal}
			if source, ok := custom[principal]; ok {
				producer.Source = ptr.To(source)
			}
			producers[id] = producer
		}
		rate := value(series)
		producer.BytesPerSecond += float32(rate)
		reported[topic] += rate
		out.Writes = append(out.Writes, api.TopologyWrite{Producer: id, Topic: topic, BytesPerSecond: float32(rate)})
	}
	for _, producer := range producers {
		out.Producers = append(out.Producers, *producer)
	}
	for i := range out.Topics {
		topic := &out.Topics[i]
		// A source's topic has no writer but the source, whose Connect
		// worker reports no telemetry.
		if topic.Source != nil {
			continue
		}
		unreported := float64(topic.BytesInPerSecond) - reported[topic.Name]
		if unreported > unreportedFloor && unreported > unreportedShare*float64(topic.BytesInPerSecond) {
			topic.UnreportedBytesInPerSecond = float32(unreported)
		}
	}

	// Consumer groups: those with committed offsets on the topics they read,
	// and those whose members have committed nothing yet.
	members := map[string]ConsumerGroup{}
	for _, g := range described {
		members[g.Name] = g
	}
	type read struct{ group, topic string }
	reads := map[read]*api.TopologyRead{}
	groups := map[string]*api.TopologyGroup{}
	group := func(name string) *api.TopologyGroup {
		g, ok := groups[name]
		if !ok {
			g = &api.TopologyGroup{Name: name, Members: len(members[name].Members)}
			groups[name] = g
		}
		return g
	}
	for _, series := range values[metrics.LagSeconds] {
		key := read{series.Labels["consumer_group"], series.Labels["topic"]}
		if _, ok := byTopic[key.topic]; !ok || platformGroup(key.group) {
			continue
		}
		seconds := value(series)
		reads[key] = &api.TopologyRead{Group: key.group, Topic: key.topic, LagSeconds: float32(seconds)}
		g := group(key.group)
		if g.LagSeconds == nil || float64(*g.LagSeconds) < seconds {
			g.LagSeconds = ptr.To(float32(seconds))
		}
	}
	for _, series := range values[metrics.LagMessages] {
		if r, ok := reads[read{series.Labels["consumer_group"], series.Labels["topic"]}]; ok {
			r.LagMessages = int64(value(series))
			g := groups[r.Group]
			g.LagMessages = ptr.To(ptr.Deref(g.LagMessages, 0) + r.LagMessages)
		}
	}
	for _, series := range values[metrics.LagCapped] {
		if r, ok := reads[read{series.Labels["consumer_group"], series.Labels["topic"]}]; ok {
			r.Capped = value(series) == 1
		}
	}
	for name, described := range members {
		if !platformGroup(name) && len(described.Members) > 0 {
			group(name)
		}
	}
	// What a group's members report reading of each topic.
	groupsOf := map[string][]string{}
	for name, described := range members {
		for _, clientID := range described.ClientIDs() {
			groupsOf[clientID] = append(groupsOf[clientID], name)
		}
	}
	for _, series := range values[metrics.ConsumerBytes] {
		topic, clientID := series.Labels["topic"], series.Labels["client_id"]
		for _, name := range groupsOf[clientID] {
			if r, ok := reads[read{name, topic}]; ok {
				r.BytesPerSecond = ptr.To(ptr.Deref(r.BytesPerSecond, 0) + float32(value(series)))
			}
		}
	}
	for _, g := range groups {
		out.Groups = append(out.Groups, *g)
	}
	for _, r := range reads {
		out.Reads = append(out.Reads, *r)
	}

	slices.SortFunc(out.Producers, func(a, b api.TopologyProducer) int { return cmp.Compare(a.Id, b.Id) })
	slices.SortFunc(out.Topics, func(a, b api.TopologyTopic) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(out.Groups, func(a, b api.TopologyGroup) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(out.Writes, func(a, b api.TopologyWrite) int {
		return cmp.Or(cmp.Compare(a.Producer, b.Producer), cmp.Compare(a.Topic, b.Topic))
	})
	slices.SortFunc(out.Reads, func(a, b api.TopologyRead) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Topic, b.Topic))
	})
	return out
}

// mergeWindow is how far back a destination's rates through its tables
// look: two of its paces, as it merges once per pace, and 15 minutes at
// least, so that a fast pace's rate does not jump with each merge.
func mergeWindow(destination *v1alpha1.SnowflakeDestination) time.Duration {
	interval := time.Duration(cmp.Or(destination.Spec.IntervalSeconds, int32(snowflake.DefaultIntervalSeconds))) * time.Second
	return max(15*time.Minute, 2*interval)
}

// mergedRate is the rows and bytes per second through a destination's
// table.
type mergedRate struct{ rows, bytes float64 }

// mergedRates returns the rates through the destinations' tables, by
// destination and table, such as run/public.orders, each over its
// destination's window.
func (s *Server) mergedRates(ctx context.Context, customerID string, destinations []v1alpha1.SnowflakeDestination, now time.Time) (map[string]mergedRate, error) {
	windows := map[time.Duration][]string{}
	for i := range destinations {
		window := mergeWindow(&destinations[i])
		windows[window] = append(windows[window], destinations[i].Name)
	}
	out := map[string]mergedRate{}
	for window, names := range windows {
		for _, q := range []metrics.Query{metrics.MergedRows, metrics.MergedBytes} {
			values, err := s.metrics.Instant(ctx, customerID, q, metrics.Filter{Window: window}, now)
			if err != nil {
				return nil, err
			}
			for _, series := range values {
				if !slices.Contains(names, series.Labels["destination"]) {
					continue
				}
				key := series.Labels["destination"] + "/" + series.Labels["table"]
				rate := out[key]
				if q == metrics.MergedRows {
					rate.rows = value(series)
				} else {
					rate.bytes = value(series)
				}
				out[key] = rate
			}
		}
	}
	return out, nil
}

// pipelineInputs are what the pipelines are made of: the customer's
// sources and destinations, the thresholds of its alerts, which say what
// is behind, the metrics, and the rates through the destinations' tables.
type pipelineInputs struct {
	sources      []v1alpha1.PostgresSource
	destinations []v1alpha1.SnowflakeDestination
	thresholds   v1alpha1.AlertSettingsSpec
	values       map[metrics.Query][]metrics.Series
	merged       map[string]mergedRate
	now          time.Time
}

// buildPipelines follows each table of the customer's sources from its
// topic into the warehouse tables that deliver it, with how far behind
// each hop is. Sources and destinations being deleted are left out.
func buildPipelines(in pipelineInputs) []api.TopologyPipeline {
	byTopic := func(q metrics.Query) map[string]float64 {
		out := map[string]float64{}
		for _, series := range in.values[q] {
			out[series.Labels["topic"]] = value(series)
		}
		return out
	}
	changes, bytesIn := byTopic(metrics.MessagesIn), byTopic(metrics.BytesIn)
	sourceBehind := map[string]float64{}
	for _, series := range in.values[metrics.SourceBehind] {
		sourceBehind[series.Labels["source"]] = value(series)
	}
	timestamps := func(q metrics.Query) map[string]time.Time {
		out := map[string]time.Time{}
		for _, series := range in.values[q] {
			if seconds := value(series); seconds > 0 {
				out[series.Labels["destination"]+"/"+series.Labels["table"]] = time.Unix(0, int64(seconds*1e9))
			}
		}
		return out
	}
	since := sinkTimes{caughtUp: timestamps(metrics.SinkCaughtUp), landing: timestamps(metrics.SinkLandingSince)}

	out := []api.TopologyPipeline{}
	for i := range in.sources {
		source := &in.sources[i]
		if source.DeletionTimestamp != nil {
			continue
		}
		phase := cmp.Or(source.Status.Phase, v1alpha1.PhasePending)
		for _, table := range specTables(source) {
			topic := cdc.TopicName(source.Name, table)
			pipeline := api.TopologyPipeline{
				Source: source.Name, Schema: table.Schema, Table: table.Name, Topic: topic,
				SourceState:      api.TopologyPipelineSourceState(phase),
				Snapshot:         api.TopologyPipelineSnapshot(v1alpha1.SnapshotPending),
				ChangesPerSecond: float32(changes[topic]), BytesPerSecond: float32(bytesIn[topic]),
				WarehouseTables: []api.TopologyWarehouseTable{},
			}
			if j := slices.IndexFunc(source.Status.Tables, func(t v1alpha1.TableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name }); j >= 0 {
				pipeline.Snapshot = api.TopologyPipelineSnapshot(source.Status.Tables[j].Snapshot)
			}
			// A stopped source's last report is not how far behind it is,
			// and Debezium reports -1 until the source reads its first change.
			if seconds, ok := sourceBehind[source.Name]; ok && seconds >= 0 && (phase == v1alpha1.PhaseStreaming || phase == v1alpha1.PhaseSnapshotting) {
				pipeline.SourceBehindSeconds = ptr.To(float32(seconds))
				pipeline.SourceBehind = seconds > float64(in.thresholds.SourceBehind.Seconds)
			}
			for j := range in.destinations {
				if warehouse, ok := warehouseTable(&in.destinations[j], source.Name, table, in, since); ok {
					pipeline.WarehouseTables = append(pipeline.WarehouseTables, warehouse)
				}
			}
			out = append(out, pipeline)
		}
	}
	slices.SortFunc(out, func(a, b api.TopologyPipeline) int {
		return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.Table, b.Table))
	})
	return out
}

// sinkTimes are when each destination's table last caught up, and when the
// sink began landing it, by destination and table.
type sinkTimes struct{ caughtUp, landing map[string]time.Time }

// warehouseTable is the destination's table of a source's table, if the
// destination delivers it. A table is behind once it has not caught up for
// longer than its destination's pace and the customer's threshold, counted
// from when the sink began landing it until it first catches up, as its
// alert has it; a paused destination's or a stopped or refused table's is
// not, as each says so itself.
func warehouseTable(destination *v1alpha1.SnowflakeDestination, source string, table cdc.Table, in pipelineInputs, since sinkTimes) (api.TopologyWarehouseTable, bool) {
	spec := v1alpha1.PostgresTable{Schema: table.Schema, Name: table.Name}
	if destination.DeletionTimestamp != nil || destination.Spec.Source != source || !slices.Contains(destination.Spec.Tables, spec) {
		return api.TopologyWarehouseTable{}, false
	}
	interval := cmp.Or(destination.Spec.IntervalSeconds, int32(snowflake.DefaultIntervalSeconds))
	key := destination.Name + "/" + table.String()
	out := api.TopologyWarehouseTable{
		Destination: destination.Name, Name: snowflake.WarehouseName(table.Name), State: api.TopologyWarehouseTableState(v1alpha1.TablePending),
		Paused: destination.Spec.State == v1alpha1.StateStopped, IntervalSeconds: interval,
		RowsPerSecond: float32(in.merged[key].rows), BytesPerSecond: float32(in.merged[key].bytes),
	}
	if i := slices.IndexFunc(destination.Status.Tables, func(t v1alpha1.DestinationTableStatus) bool { return t.Schema == table.Schema && t.Name == table.Name }); i >= 0 {
		status := destination.Status.Tables[i]
		out.State = api.TopologyWarehouseTableState(status.State)
		if status.WarehouseTable != "" {
			out.Name = status.WarehouseTable
		}
		if status.Message != "" {
			out.Message = ptr.To(status.Message)
		}
	}
	// What an earlier destination of the name reported is not this one's.
	current := func(times map[string]time.Time) (time.Time, bool) {
		at, ok := times[key]
		return at, ok && !at.Before(destination.CreationTimestamp.Time)
	}
	from, ok := current(since.caughtUp)
	if ok {
		out.BehindSeconds = ptr.To(float32(max(0, in.now.Sub(from).Seconds())))
	} else {
		from, ok = current(since.landing)
	}
	out.Behind = ok && !out.Paused && out.State != api.TopologyWarehouseTableState(v1alpha1.TableStopped) &&
		out.State != api.TopologyWarehouseTableState(v1alpha1.TableRefused) &&
		in.now.Sub(from).Seconds() > float64(interval)+float64(in.thresholds.DestinationBehind.Seconds)
	return out, true
}
