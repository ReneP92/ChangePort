package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/ReneP92/changeport/internal/provisioning"
)

// LagAdmin is the part of the Kafka Admin API the lag collector uses;
// *kadm.Client implements it. It needs Describe on groups and topics, and
// never reads a message: only the collector's Markers fetch.
type LagAdmin interface {
	ListGroupsByType(ctx context.Context, types []string, filterStates ...string) (kadm.ListedGroups, error)
	FetchManyOffsets(ctx context.Context, groups ...string) kadm.FetchOffsetsResponses
	ListStartOffsets(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)
	ListEndOffsets(ctx context.Context, topics ...string) (kadm.ListedOffsets, error)
	ListOffsetsAfterMilli(ctx context.Context, millisecond int64, topics ...string) (kadm.ListedOffsets, error)
}

var _ LagAdmin = (*kadm.Client)(nil)

// lagGroupTypes are the groups that commit offsets: classic consumer groups
// and KIP-848 consumer groups. Share groups keep no committed offsets.
var lagGroupTypes = []string{"classic", "consumer"}

// Anchors are the ages at which the collector looks up offsets in Kafka's
// time index, newest first. They stay inside the brokers' 24 hours of local
// retention, so lookups never read the tiered storage indexes. Lag older
// than the last anchor is reported as that anchor and flagged as capped.
var Anchors = []time.Duration{
	15 * time.Second, 30 * time.Second, 45 * time.Second, time.Minute, 90 * time.Second,
	2 * time.Minute, 3 * time.Minute, 5 * time.Minute, 450 * time.Second, 10 * time.Minute,
	15 * time.Minute, 20 * time.Minute, 30 * time.Minute, 45 * time.Minute, time.Hour,
	90 * time.Minute, 2 * time.Hour, 3 * time.Hour, 4 * time.Hour, 6 * time.Hour,
	9 * time.Hour, 12 * time.Hour, 18 * time.Hour, 23 * time.Hour,
}

// Age estimates the age of the oldest unconsumed message of a partition: the
// message at committed offset committed, when the partition ends at end.
// anchorOffsets[i] is the first offset produced at or after now-Anchors[i],
// or end when there is none. It interpolates linearly between the two
// anchors around the committed offset, assuming timestamps grow with offsets,
// so the estimate always lies between those two anchors: exact under steady
// traffic, off by at most the gap between them otherwise. It reports capped
// when the message is older than the oldest anchor.
func Age(committed, end int64, now time.Time, anchorOffsets []int64) (age time.Duration, capped bool) {
	if committed >= end {
		return 0, false
	}
	// The newer bound starts at (now, end).
	newerTime, newerOffset := now, end
	for i, offset := range anchorOffsets {
		anchorTime := now.Add(-Anchors[i])
		if offset <= committed {
			// The message was produced at or after this anchor and before the
			// newer bound: interpolate between the two.
			span := newerOffset - offset
			position := time.Duration(0)
			if span > 0 {
				position = time.Duration(float64(newerTime.Sub(anchorTime)) * float64(committed-offset) / float64(span))
			}
			return now.Sub(anchorTime.Add(position)), false
		}
		newerTime, newerOffset = anchorTime, offset
	}
	return Anchors[len(Anchors)-1], true
}

// lagKey identifies one series: a consumer group reading a topic.
type lagKey struct{ group, topic string }

type lagValue struct {
	seconds  float64
	messages int64
	capped   bool
	// lost counts the partitions whose committed offset is below the log's
	// start: retention deleted messages the group never read; -1 when the
	// starts could not be looked up.
	lost int
	// committed is the sum of the group's committed offsets on the topic,
	// and movedAt when the agent first saw it, or saw it change.
	committed int64
	movedAt   time.Time
	// offsets are the committed offsets by partition when the agent last
	// measured, at measuredAt.
	offsets    map[int32]int64
	measuredAt time.Time
}

// LagCollector measures each consumer group's lag per topic, in messages and
// in seconds, and serves the last measurement as Prometheus metrics. Groups
// and topics that disappear stop being reported at the next measurement.
type LagCollector struct {
	Admin LagAdmin
	// Markers, when set, looks at the few offsets a group is behind on a
	// partition, and counts the messages among them: with none, only
	// transaction markers, the group has read every message.
	Markers Markers
	// MaxSeries caps the group and topic pairs reported; the rest are
	// dropped and counted.
	MaxSeries int
	Now       func() time.Time

	mu       sync.Mutex
	snapshot map[lagKey]lagValue

	collections *prometheus.CounterVec
	dropped     prometheus.Counter
}

var (
	lagSecondsDesc = prometheus.NewDesc("changeport_consumergroup_lag_seconds",
		"Age of the oldest message the consumer group has not consumed yet, the highest over the topic's partitions.",
		[]string{"consumer_group", "topic"}, nil)
	lagMessagesDesc = prometheus.NewDesc("changeport_consumergroup_lag_messages",
		"Messages the consumer group has not consumed yet, summed over the topic's partitions.",
		[]string{"consumer_group", "topic"}, nil)
	lagCappedDesc = prometheus.NewDesc("changeport_consumergroup_lag_capped",
		"1 when the lag is older than the oldest time the agent looks up (23 hours), so lag_seconds is a lower bound.",
		[]string{"consumer_group", "topic"}, nil)
	lagMeasuredDesc = prometheus.NewDesc("changeport_consumergroup_lag_measured_timestamp_seconds",
		"When the consumer group's lag on the topic was last measured.",
		[]string{"consumer_group", "topic"}, nil)
	committedDesc = prometheus.NewDesc("changeport_consumergroup_committed_timestamp_seconds",
		"When the consumer group's committed offsets on the topic last moved, as far as the agent saw since it started.",
		[]string{"consumer_group", "topic"}, nil)
	committedOffsetsDesc = prometheus.NewDesc("changeport_consumergroup_committed_offsets",
		"The consumer group's committed offsets on the topic, summed over its partitions: their rate is how many messages a second the group consumes.",
		[]string{"consumer_group", "topic"}, nil)
	lostDesc = prometheus.NewDesc("changeport_consumergroup_partitions_behind_log_start",
		"Partitions of the topic whose committed offset is below the log's start, as retention deleted messages the consumer group never read.",
		[]string{"consumer_group", "topic"}, nil)
)

// NewLagCollector returns a collector registered with registry.
func NewLagCollector(admin LagAdmin, registry prometheus.Registerer) *LagCollector {
	c := &LagCollector{
		Admin:     admin,
		MaxSeries: 2000,
		Now:       time.Now,
		collections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "changeport_agent_lag_collections_total",
			Help: "Measurements of consumer group lag, by result (ok or error).",
		}, []string{"result"}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "changeport_agent_lag_series_dropped_total",
			Help: "Consumer group and topic pairs left out because of the series cap.",
		}),
	}
	registry.MustRegister(c, c.collections, c.dropped)
	for _, result := range []string{"ok", "error"} {
		c.collections.WithLabelValues(result)
	}
	return c
}

// Describe implements prometheus.Collector.
func (c *LagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- lagSecondsDesc
	ch <- lagMessagesDesc
	ch <- lagCappedDesc
	ch <- lagMeasuredDesc
	ch <- committedDesc
	ch <- committedOffsetsDesc
	ch <- lostDesc
}

// Collect implements prometheus.Collector with the last measurement.
func (c *LagCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, value := range c.snapshot {
		capped := 0.0
		if value.capped {
			capped = 1
		}
		ch <- prometheus.MustNewConstMetric(lagSecondsDesc, prometheus.GaugeValue, value.seconds, key.group, key.topic)
		ch <- prometheus.MustNewConstMetric(lagMessagesDesc, prometheus.GaugeValue, float64(value.messages), key.group, key.topic)
		ch <- prometheus.MustNewConstMetric(lagCappedDesc, prometheus.GaugeValue, capped, key.group, key.topic)
		ch <- prometheus.MustNewConstMetric(lagMeasuredDesc, prometheus.GaugeValue, float64(value.measuredAt.Unix()), key.group, key.topic)
		ch <- prometheus.MustNewConstMetric(committedDesc, prometheus.GaugeValue, float64(value.movedAt.Unix()), key.group, key.topic)
		ch <- prometheus.MustNewConstMetric(committedOffsetsDesc, prometheus.GaugeValue, float64(value.committed), key.group, key.topic)
		if value.lost >= 0 {
			ch <- prometheus.MustNewConstMetric(lostDesc, prometheus.GaugeValue, float64(value.lost), key.group, key.topic)
		}
	}
}

// Measure measures every consumer group's lag and replaces the snapshot. A
// group and topic whose offsets could not all be looked up carry their last
// measurement forward rather than report a wrong one (see carried); the
// lookup errors are returned.
func (c *LagCollector) Measure(ctx context.Context) error {
	c.mu.Lock()
	previous := c.snapshot
	c.mu.Unlock()
	snapshot, err := c.measure(ctx, previous)
	if snapshot != nil {
		c.mu.Lock()
		c.snapshot = snapshot
		c.mu.Unlock()
	}
	if err != nil {
		c.collections.WithLabelValues("error").Inc()
		return err
	}
	c.collections.WithLabelValues("ok").Inc()
	return nil
}

func (c *LagCollector) measure(ctx context.Context, previous map[lagKey]lagValue) (map[lagKey]lagValue, error) {
	listed, err := c.Admin.ListGroupsByType(ctx, lagGroupTypes)
	if err != nil {
		return nil, fmt.Errorf("list groups: %w", err)
	}
	groups := listed.Groups()
	snapshot := map[lagKey]lagValue{}
	if len(groups) == 0 {
		return snapshot, nil
	}
	fetched := c.Admin.FetchManyOffsets(ctx, groups...)
	var errs []error
	committed := map[lagKey]map[int32]int64{}
	topicSet := map[string]bool{}
	for _, response := range fetched {
		if response.Err != nil {
			errs = append(errs, fmt.Errorf("fetch offsets of group %s: %w", response.Group, response.Err))
			continue
		}
		response.Fetched.Each(func(o kadm.OffsetResponse) {
			if o.Err == nil && o.At < 0 || internal(o.Topic) {
				return
			}
			key := lagKey{response.Group, o.Topic}
			if committed[key] == nil {
				committed[key] = map[int32]int64{}
			}
			committed[key][o.Partition] = o.At
			if o.Err != nil {
				committed[key][o.Partition] = notKnown
			}
			topicSet[o.Topic] = true
		})
	}
	if len(committed) == 0 {
		return snapshot, errors.Join(errs...)
	}
	topics := sortedKeys(topicSet)
	ends, err := c.Admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, errors.Join(append(errs, fmt.Errorf("list end offsets: %w", err))...)
	}
	// Where each partition's log starts, after retention: with tiered
	// storage, the oldest message kept anywhere. Only the lost partitions
	// and those the sink has yet to read need it, so without it the other
	// groups' lag is still measured.
	starts, err := c.Admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		errs = append(errs, fmt.Errorf("list start offsets: %w", err))
		starts = nil
	}

	// Where each group has read up to: past the end's markers, when they
	// are all it has left, and how many messages it has left if few.
	positions := make(map[lagKey]map[int32]int64, len(committed))
	for key, partitions := range committed {
		positions[key] = partitions
		if strings.HasPrefix(key.group, provisioning.SinkGroupPrefix) {
			positions[key] = withUnread(key.topic, partitions, ends, starts)
		}
	}
	read, left, err := c.read(ctx, positions, ends)
	if err != nil {
		errs = append(errs, err)
	}

	// Look up the anchors only for topics with a lagging partition.
	lagging := map[string]bool{}
	for key, partitions := range read {
		for partition, offset := range partitions {
			if end, ok := ends.Lookup(key.topic, partition); ok && end.Err == nil && offset < end.Offset {
				lagging[key.topic] = true
			}
		}
	}
	now := c.Now()
	anchors := make([]kadm.ListedOffsets, len(Anchors))
	if len(lagging) > 0 {
		laggingTopics := sortedKeys(lagging)
		for i, anchor := range Anchors {
			anchors[i], err = c.Admin.ListOffsetsAfterMilli(ctx, now.Add(-anchor).UnixMilli(), laggingTopics...)
			if err != nil {
				return nil, errors.Join(append(errs, fmt.Errorf("list offsets %s ago: %w", anchor, err))...)
			}
		}
	}

	keys := make([]lagKey, 0, len(committed))
	for key := range committed {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b lagKey) int {
		return cmp.Or(cmp.Compare(a.group, b.group), cmp.Compare(a.topic, b.topic))
	})
	for _, key := range keys {
		if len(snapshot) >= c.MaxSeries {
			c.dropped.Inc()
			continue
		}
		value, ok, err := lagOf(key.topic, read[key], left[key], ends, anchors, now)
		if err != nil {
			errs = append(errs, fmt.Errorf("group %s: %w", key.group, err))
			if last, found := previous[key]; found {
				snapshot[key] = carried(last, key.topic, read[key], left[key], ends, now)
			}
			continue
		}
		if ok {
			// A group's offsets that did not move since the last measurement
			// keep when they last did.
			value.committed, value.movedAt = sum(committed[key]), now
			if last, found := previous[key]; found && last.committed == value.committed {
				value.movedAt = last.movedAt
			}
			value.offsets, value.measuredAt = maps.Clone(positions[key]), now
			value.lost = behindStart(key.topic, committed[key], starts)
			snapshot[key] = value
		}
	}
	return snapshot, errors.Join(errs...)
}

// withUnread adds the partitions of a topic that the sink's group has no
// position on to those it has. The sink commits every partition when it
// catches up, so the others came since, and all they hold waits: their
// position is the log's start, or notKnown without it.
func withUnread(topic string, committed map[int32]int64, ends, starts kadm.ListedOffsets) map[int32]int64 {
	positions := maps.Clone(committed)
	for partition := range ends[topic] {
		if _, ok := committed[partition]; ok {
			continue
		}
		positions[partition] = notKnown
		if start, ok := starts.Lookup(topic, partition); ok && start.Err == nil {
			positions[partition] = start.Offset
		}
	}
	return positions
}

// notKnown is the position of a partition that could not be looked up.
const notKnown = -1

// read returns each group's committed offsets, with those that only
// transaction markers keep from the partition's end moved to the end, and
// the messages left on the other partitions it is close to the end of. Each
// partition is looked at once from an offset, however many groups stop
// there. A failed look leaves the committed offset, and the lag it shows.
func (c *LagCollector) read(ctx context.Context, committed map[lagKey]map[int32]int64, ends kadm.ListedOffsets) (read, left map[lagKey]map[int32]int64, err error) {
	if c.Markers == nil {
		return committed, nil, nil
	}
	type at struct {
		topic     string
		partition int32
		offset    int64
	}
	looked := map[at]int64{}
	var errs []error
	read = make(map[lagKey]map[int32]int64, len(committed))
	left = map[lagKey]map[int32]int64{}
	for key, partitions := range committed {
		read[key], left[key] = maps.Clone(partitions), map[int32]int64{}
		for partition, offset := range partitions {
			end, ok := ends.Lookup(key.topic, partition)
			if !ok || end.Err != nil || offset == notKnown || offset >= end.Offset || end.Offset-offset > markerGap {
				continue
			}
			where := at{key.topic, partition, offset}
			messages, seen := looked[where]
			if !seen {
				var err error
				messages, err = c.Markers.Messages(ctx, key.topic, partition, offset, end.Offset)
				if err != nil {
					errs = append(errs, fmt.Errorf("look at the end of %s-%d: %w", key.topic, partition, err))
					messages = end.Offset - offset
				}
				looked[where] = messages
			}
			if messages == 0 {
				read[key][partition] = end.Offset
			} else {
				left[key][partition] = messages
			}
		}
	}
	return read, left, errors.Join(errs...)
}

// lagOf combines a group's partitions of one topic: the highest age and the
// sum of messages. It reports nothing when no partition's end is known, as
// of a deleted topic, and an error when only some partitions' could be
// looked up, as what waits on the others is not known, or when an anchor of
// a lagging partition could not: a missing anchor would read as "no message
// since", and overstate the lag.
// left are the messages left of the partitions they were counted of.
func lagOf(topic string, committed, left map[int32]int64, ends kadm.ListedOffsets, anchors []kadm.ListedOffsets, now time.Time) (lagValue, bool, error) {
	var value lagValue
	switch known := knownPartitions(topic, committed, ends); {
	case known == 0:
		return lagValue{}, false, nil
	case known < len(committed):
		return lagValue{}, false, fmt.Errorf("where %d of the %d partitions of %s start or end is not known", len(committed)-known, len(committed), topic)
	}
	for partition, offset := range committed {
		end, _ := ends.Lookup(topic, partition)
		if offset >= end.Offset {
			continue
		}
		value.messages += messagesLeft(left, partition, offset, end.Offset)
		anchorOffsets := make([]int64, len(anchors))
		for i, listed := range anchors {
			o, ok := listed.Lookup(topic, partition)
			switch {
			case !ok:
				return lagValue{}, false, fmt.Errorf("no offset of %s-%d %s ago", topic, partition, Anchors[i])
			case o.Err != nil:
				return lagValue{}, false, fmt.Errorf("offset of %s-%d %s ago: %w", topic, partition, Anchors[i], o.Err)
			case o.Offset < 0:
				// No message at or after the anchor: the partition's end.
				anchorOffsets[i] = end.Offset
			default:
				anchorOffsets[i] = o.Offset
			}
		}
		age, capped := Age(offset, end.Offset, now, anchorOffsets)
		value.seconds = max(value.seconds, age.Seconds())
		value.capped = value.capped || capped
	}
	return value, true, nil
}

// knownPartitions counts the partitions whose position and end are known.
func knownPartitions(topic string, committed map[int32]int64, ends kadm.ListedOffsets) int {
	known := 0
	for partition, offset := range committed {
		if end, ok := ends.Lookup(topic, partition); ok && end.Err == nil && offset != notKnown {
			known++
		}
	}
	return known
}

// carried is a group's lag when its anchors could not be looked up, for
// example while its topic switches to tiered storage. A group that consumed
// nothing since the last measurement still waits on the same oldest message,
// which is older by exactly the time since: its lag carries forward, and its
// messages behind are counted again from the ends, which need no anchors. A
// group that moved keeps its last measurement, as a missing anchor would read
// as "no message since" and overstate its lag, and so does one with a
// partition whose position or end is not known.
func carried(last lagValue, topic string, committed, left map[int32]int64, ends kadm.ListedOffsets, now time.Time) lagValue {
	if !maps.Equal(last.offsets, committed) || knownPartitions(topic, committed, ends) < len(committed) {
		return last
	}
	value := last
	if !last.capped {
		value.seconds += now.Sub(last.measuredAt).Seconds()
	}
	value.messages = 0
	for partition, offset := range committed {
		if end, _ := ends.Lookup(topic, partition); offset < end.Offset {
			value.messages += messagesLeft(left, partition, offset, end.Offset)
		}
	}
	value.measuredAt = now
	return value
}

// messagesLeft are the messages a group has yet to read of a partition: as
// counted, or else one for each offset.
func messagesLeft(left map[int32]int64, partition int32, offset, end int64) int64 {
	if messages, ok := left[partition]; ok {
		return messages
	}
	return end - offset
}

// behindStart counts the partitions whose committed offset is below the
// start of the log: the group's next fetch there finds the messages gone.
// It is -1 without the starts.
func behindStart(topic string, committed map[int32]int64, starts kadm.ListedOffsets) int {
	if starts == nil {
		return -1
	}
	lost := 0
	for partition, offset := range committed {
		if start, ok := starts.Lookup(topic, partition); ok && start.Err == nil && offset < start.Offset {
			lost++
		}
	}
	return lost
}

func sum(offsets map[int32]int64) int64 {
	var total int64
	for _, offset := range offsets {
		total += offset
	}
	return total
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
