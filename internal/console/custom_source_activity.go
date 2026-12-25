package console

import (
	"cmp"
	"context"
	"net/http"
	"slices"
	"time"

	"k8s.io/utils/ptr"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/console/api"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/provisioning"
)

// writingWindow is how far back a custom source's status looks for its
// writes. The brokers' rate of a user covers its quota window
// (provisioning.QuotaWindow) and is scraped every 30 seconds: over a few
// scrapes, a source that writes in bursts does not flicker to idle, and a
// new one shows writing from its first scrape.
const writingWindow = 2 * time.Minute

// detailWindow is how far back a custom source's detail looks: a few of the
// minutes at which clients push their metrics.
const detailWindow = 5 * time.Minute

// customSourcesActivity returns whether each of the customer's custom
// sources writes now, by name, as the brokers measure its user
// (docs/custom-sources.md); user narrows the queries to one source's user.
// It returns none when the metrics store can't say, as the sources are no
// less useful without it. Sources being deleted have none.
func (s *Server) customSourcesActivity(ctx context.Context, customerID string, sources []v1alpha1.CustomSource, user string, now time.Time) map[string]api.CustomSourceActivity {
	if s.metrics == nil || len(sources) == 0 {
		return nil
	}
	rates, err := s.metrics.Instant(ctx, customerID, metrics.UserBytesIn, metrics.Filter{User: user, Window: writingWindow}, now)
	if err != nil {
		s.logger.WarnContext(ctx, "could not read what custom sources write", "customer", customerID, "error", err.Error())
		return nil
	}
	lastWrites, err := s.metrics.Instant(ctx, customerID, metrics.UserLastWrite, metrics.Filter{User: user}, now)
	if err != nil {
		s.logger.WarnContext(ctx, "could not read when custom sources last wrote", "customer", customerID, "error", err.Error())
		return nil
	}
	rate, lastWrite := map[string]float64{}, map[string]time.Time{}
	for _, series := range rates {
		rate[series.Labels["user"]] = value(series)
	}
	for _, series := range lastWrites {
		if seconds := value(series); seconds > 0 {
			lastWrite[series.Labels["user"]] = time.Unix(0, int64(seconds*1e9)).UTC()
		}
	}
	out := map[string]api.CustomSourceActivity{}
	for i := range sources {
		if sources[i].DeletionTimestamp == nil {
			user := provisioning.CustomSourceUser(sources[i].Name)
			out[sources[i].Name] = sourceActivity(sources[i].CreationTimestamp.Time, rate[user], lastWrite[user], now)
		}
	}
	return out
}

// sourceActivity is a custom source's status from what the brokers measure
// of its user: writing while they measure any bytes, idle since its last
// write, and waiting until its first, as far back as the metrics store
// keeps samples; a source older than that which wrote nothing since is idle,
// since a time the store no longer knows.
func sourceActivity(created time.Time, rate float64, lastWrite, now time.Time) api.CustomSourceActivity {
	switch {
	case rate > 0:
		return api.CustomSourceActivity{State: api.CustomSourceActivityStateWriting, BytesPerSecond: float32(rate)}
	// What an earlier source of the name wrote is not this one's.
	case !lastWrite.IsZero() && !lastWrite.Before(created):
		return api.CustomSourceActivity{State: api.CustomSourceActivityStateIdle, LastWriteAt: ptr.To(lastWrite)}
	case now.Sub(created) > metrics.Retention:
		return api.CustomSourceActivity{State: api.CustomSourceActivityStateIdle}
	}
	return api.CustomSourceActivity{State: api.CustomSourceActivityStateWaiting}
}

// GetSourceActivity implements api.StrictServerInterface: what a custom
// source's programs report writing to each of its topics (KIP-714).
func (s *Server) GetSourceActivity(ctx context.Context, request api.GetSourceActivityRequestObject) (api.GetSourceActivityResponseObject, error) {
	caller, refused, err := s.sourceCaller(ctx, false)
	switch {
	case err != nil:
		return nil, err
	case refused != nil && forbidden(refused):
		return api.GetSourceActivity403JSONResponse{ForbiddenJSONResponse: api.ForbiddenJSONResponse(*refused)}, nil
	case refused != nil:
		return api.GetSourceActivity404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*refused)}, nil
	}
	source, p, err := s.existingCustomSource(ctx, caller, request.Source)
	switch {
	case err != nil:
		return nil, err
	case p != nil:
		return api.GetSourceActivity404JSONResponse{NotFoundJSONResponse: api.NotFoundJSONResponse(*p)}, nil
	}
	unavailable := api.GetSourceActivity503JSONResponse{NotConfiguredJSONResponse: api.NotConfiguredJSONResponse{
		Status: http.StatusServiceUnavailable,
		Title:  "Metrics unavailable",
		Detail: ptr.To("Changeport can't read its metrics right now; rates and clients per topic show again once it can."),
	}}
	if s.metrics == nil {
		return unavailable, nil
	}
	filter := metrics.Filter{User: provisioning.CustomSourceUser(source.Name), Window: detailWindow}
	values := map[metrics.Query][]metrics.Series{}
	now := time.Now()
	for _, q := range []metrics.Query{metrics.ProducerBytes, metrics.ProducerRecords, metrics.ProducerInstances, metrics.ProducerTopicErrors, metrics.ProducerErrors} {
		if values[q], err = s.metrics.Instant(ctx, caller.id(), q, filter, now); err != nil {
			s.logger.WarnContext(ctx, "could not read what a custom source's clients report", "customer", caller.id(), "source", source.Name, "error", err.Error())
			return unavailable, nil
		}
	}
	return api.GetSourceActivity200JSONResponse(sourceDetail(source.Spec.Topics, values)), nil
}

// sourceDetail puts what a custom source's clients report together, per
// topic and client ID, for each of its topics. The metrics are its user's
// alone, which may write no other topics. A client shows once it has a
// rate, from its second push: before, it would show writing nothing.
func sourceDetail(topics []string, values map[metrics.Query][]metrics.Series) api.CustomSourceActivityDetail {
	out := api.CustomSourceActivityDetail{Topics: make([]api.CustomSourceTopicActivity, len(topics))}
	byTopic := map[string]*api.CustomSourceTopicActivity{}
	for i, name := range topics {
		out.Topics[i] = api.CustomSourceTopicActivity{Name: name, Clients: []api.CustomSourceClient{}}
		byTopic[name] = &out.Topics[i]
	}
	type writer struct{ topic, clientID string }
	clients := map[writer]*api.CustomSourceClient{}
	for _, series := range values[metrics.ProducerBytes] {
		if topic, ok := byTopic[series.Labels["topic"]]; ok {
			key := writer{topic.Name, series.Labels["client_id"]}
			clients[key] = &api.CustomSourceClient{ClientId: key.clientID}
		}
	}
	each := func(q metrics.Query, add func(topic *api.CustomSourceTopicActivity, client *api.CustomSourceClient, value float32)) {
		for _, series := range values[q] {
			topic, ok := byTopic[series.Labels["topic"]]
			if !ok {
				continue
			}
			if client, ok := clients[writer{topic.Name, series.Labels["client_id"]}]; ok {
				add(topic, client, float32(value(series)))
			}
		}
	}
	each(metrics.ProducerBytes, func(topic *api.CustomSourceTopicActivity, client *api.CustomSourceClient, v float32) {
		topic.BytesPerSecond += v
		client.BytesPerSecond += v
	})
	each(metrics.ProducerRecords, func(topic *api.CustomSourceTopicActivity, client *api.CustomSourceClient, v float32) {
		topic.RecordsPerSecond += v
		client.RecordsPerSecond += v
	})
	each(metrics.ProducerInstances, func(_ *api.CustomSourceTopicActivity, client *api.CustomSourceClient, v float32) {
		client.Instances += int(v)
	})
	for _, series := range values[metrics.ProducerTopicErrors] {
		if topic, ok := byTopic[series.Labels["topic"]]; ok {
			topic.ErrorsPerSecond += float32(value(series))
		}
	}
	for _, series := range values[metrics.ProducerErrors] {
		out.ErrorsPerSecond += float32(value(series))
	}
	for key, client := range clients {
		byTopic[key.topic].Clients = append(byTopic[key.topic].Clients, *client)
	}
	for i := range out.Topics {
		slices.SortFunc(out.Topics[i].Clients, func(a, b api.CustomSourceClient) int {
			return cmp.Or(cmp.Compare(b.BytesPerSecond, a.BytesPerSecond), cmp.Compare(a.ClientId, b.ClientId))
		})
	}
	return out
}
