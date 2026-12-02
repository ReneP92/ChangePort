package console

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/internal/clusters"
	"github.com/ReneP92/changeport/internal/metrics"
	"github.com/ReneP92/changeport/internal/provisioning"
	"github.com/ReneP92/changeport/internal/topics"
)

// Clusters reads what the console shows of a customer's Kafka cluster.
type Clusters interface {
	// Brokers returns the cluster's broker pods.
	Brokers(ctx context.Context, customerID string) ([]Broker, error)
	// KafkaVersion returns the Kafka version the cluster runs, as Strimzi
	// reports it, or "" before it does.
	KafkaVersion(ctx context.Context, customerID string) (string, error)
	// Topics returns the customer's topics and their settings, by name, or
	// an error satisfying errors.Is(err, clusters.ErrNotReady).
	Topics(ctx context.Context, customerID string) ([]TopicSettings, error)
	// AdminCredentials returns the admin user's sasl.jaas.config, or an
	// error satisfying errors.Is(err, clusters.ErrNotReady).
	AdminCredentials(ctx context.Context, customerID string) (string, error)
	// ListenerCA returns the PEM certificate of the CA of the public
	// listener's certificate, or "" when clients trust it by default or it
	// is not issued yet.
	ListenerCA(ctx context.Context, customerID string) (string, error)
	// Load returns what the topic policy needs to know of the cluster: every
	// topic's name, internal ones included, the partition replicas, and the
	// brokers.
	Load(ctx context.Context, customerID string) (topics.Cluster, error)
	// CreateTopic creates topic, or returns ErrTopicExists.
	CreateTopic(ctx context.Context, customerID string, topic topics.Topic) error
	// DeleteTopic deletes a topic, or returns ErrNoSuchTopic.
	DeleteTopic(ctx context.Context, customerID, name string) error
	// AlterTopic changes a topic's configs, then its partitions, and
	// returns what of the alteration it applied, also when a later step
	// fails: ErrNoSuchTopic, ErrTopicChanged, or another error.
	AlterTopic(ctx context.Context, customerID, name string, alteration topics.Alteration) (topics.Alteration, error)
	// TopicConsumerGroups returns the consumer groups with committed offsets
	// on a topic, by name.
	TopicConsumerGroups(ctx context.Context, customerID, topic string) ([]string, error)
	// TopicStarts returns the first offset each of the topics that exist
	// still holds in its first partition, by name, as a Snowflake
	// destination's sink reads a source's topics: above 0 once retention
	// dropped the first messages.
	TopicStarts(ctx context.Context, customerID string, topics []string) (map[string]int64, error)
	// ConsumerGroups describes every consumer group: its state, and each
	// member with what it reads, for the topology map and the diagnoses.
	ConsumerGroups(ctx context.Context, customerID string) ([]ConsumerGroup, error)
	// GroupPositions returns where a consumer group is on every partition
	// of the topics, or of every topic it has a position on without any,
	// and where to puts it: ErrNoSuchTopic for a topic that does not exist.
	GroupPositions(ctx context.Context, customerID, group string, topics []string, to Position) ([]PartitionPosition, error)
	// CommitGroupOffsets moves a consumer group to the positions' targets,
	// and returns those Kafka moved it to, also when it fails on others:
	// ErrGroupActive while the group has members.
	CommitGroupOffsets(ctx context.Context, customerID, group string, positions []PartitionPosition) ([]PartitionPosition, error)
	// Transactions returns the transactions open on the cluster, with the
	// messages each holds back from read_committed consumers.
	Transactions(ctx context.Context, customerID string) ([]Transaction, error)
	// Producers returns the producers Kafka keeps state for on the topics'
	// partitions: the idempotent and transactional ones.
	Producers(ctx context.Context, customerID string, topics ...string) ([]PartitionProducer, error)
}

// ConsumerGroup is a consumer group as Kafka describes it.
type ConsumerGroup struct {
	Name string
	// State is Kafka's, such as Empty, Stable, PreparingRebalance or, for
	// KIP-848 groups, Reconciling.
	State   string
	Members []GroupMember
}

// GroupMember is one member of a consumer group.
type GroupMember struct {
	ClientID string
	// Assigned is how many partitions of each topic the member reads.
	Assigned map[string]int
}

// ClientIDs are the group's members' client IDs, each once.
func (g ConsumerGroup) ClientIDs() []string {
	var ids []string
	for _, member := range g.Members {
		if !slices.Contains(ids, member.ClientID) {
			ids = append(ids, member.ClientID)
		}
	}
	return ids
}

// ErrTopicExists means a topic of that name exists already.
var ErrTopicExists = errors.New("the topic exists")

// ErrNoSuchTopic means there is no topic of that name.
var ErrNoSuchTopic = errors.New("no such topic")

// ErrTopicChanged means a topic changed since it was read, as when another
// admin added partitions meanwhile.
var ErrTopicChanged = errors.New("the topic changed meanwhile")

// Metrics reads the console's named queries.
type Metrics interface {
	Instant(ctx context.Context, tenant string, q metrics.Query, filter metrics.Filter, at time.Time) ([]metrics.Series, error)
	Range(ctx context.Context, tenant string, q metrics.Query, filter metrics.Filter, start, end time.Time, step time.Duration) ([]metrics.Series, error)
	// Fleet returns a query over every customer's cluster, by tenant, for
	// the operators' fleet view only.
	Fleet(ctx context.Context, q metrics.FleetQuery, at time.Time) (map[string]float64, error)
}

// Broker is one broker pod.
type Broker struct {
	Name     string
	Ready    bool
	Zone     string
	Restarts int
}

// TopicSettings is a topic as Kafka describes it.
type TopicSettings struct {
	Name              string
	Partitions        int
	ReplicationFactor int
	// Tiered is whether remote.storage.enable is on.
	Tiered        bool
	CleanupPolicy string
	// RetentionMs is retention.ms, or nil for no limit.
	RetentionMs *int64
	// MaxMessageBytes is max.message.bytes, the largest message it accepts.
	MaxMessageBytes int64
	// Described is whether Kafka described its configs; without them, the
	// fields above are unknown rather than defaults.
	Described bool
}

// KubeClusters implements Clusters with the Kubernetes API, as the console's
// service account, and the customers' Kafka clusters, as their
// changeport-console Kafka users.
type KubeClusters struct {
	Client client.Reader
	Kafka  *clusters.Pool
}

var _ Clusters = KubeClusters{}

// Brokers implements Clusters.
func (k KubeClusters) Brokers(ctx context.Context, customerID string) ([]Broker, error) {
	spec := provisioning.Spec{CustomerID: customerID}
	var pods corev1.PodList
	err := k.Client.List(ctx, &pods, client.InNamespace(spec.Namespace()),
		client.MatchingLabels{"strimzi.io/cluster": spec.ClusterName(), "strimzi.io/broker-role": "true"})
	if err != nil {
		return nil, fmt.Errorf("list the brokers of customer %s: %w", customerID, err)
	}
	brokers := make([]Broker, 0, len(pods.Items))
	for _, pod := range pods.Items {
		broker := Broker{Name: pod.Name, Zone: pod.Labels["topology.kubernetes.io/zone"]}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady {
				broker.Ready = condition.Status == corev1.ConditionTrue
			}
		}
		for _, container := range pod.Status.ContainerStatuses {
			broker.Restarts += int(container.RestartCount)
		}
		brokers = append(brokers, broker)
	}
	slices.SortFunc(brokers, func(a, b Broker) int { return strings.Compare(a.Name, b.Name) })
	return brokers, nil
}

// KafkaVersion implements Clusters, from the Kafka resource's status.
func (k KubeClusters) KafkaVersion(ctx context.Context, customerID string) (string, error) {
	spec := provisioning.Spec{CustomerID: customerID}
	kafka := &unstructured.Unstructured{}
	kafka.SetGroupVersionKind(schema.GroupVersionKind{Group: "kafka.strimzi.io", Version: "v1", Kind: "Kafka"})
	err := k.Client.Get(ctx, client.ObjectKey{Namespace: spec.Namespace(), Name: spec.ClusterName()}, kafka)
	if apierrors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the Kafka cluster of customer %s: %w", customerID, err)
	}
	version, _, err := unstructured.NestedString(kafka.Object, "status", "kafkaVersion")
	return version, err
}

// Topics implements Clusters. Internal topics, whose names start with two
// underscores, are Kafka's own.
func (k KubeClusters) Topics(ctx context.Context, customerID string) ([]TopicSettings, error) {
	// Current metadata, so that a topic shows as soon as it is created and
	// goes as soon as it is deleted.
	metadata, err := k.Kafka.Metadata(ctx, customerID)
	if err != nil {
		return nil, fmt.Errorf("list the topics of customer %s: %w", customerID, err)
	}
	var topics []TopicSettings
	for _, topic := range metadata.Topics {
		if topic.Topic == nil || topic.ErrorCode != 0 || strings.HasPrefix(*topic.Topic, "__") {
			continue
		}
		settings := TopicSettings{Name: *topic.Topic, Partitions: len(topic.Partitions)}
		for _, partition := range topic.Partitions {
			settings.ReplicationFactor = max(settings.ReplicationFactor, len(partition.Replicas))
		}
		topics = append(topics, settings)
	}
	if len(topics) == 0 {
		return topics, nil
	}
	slices.SortFunc(topics, func(a, b TopicSettings) int { return strings.Compare(a.Name, b.Name) })
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(topics))
	for i, topic := range topics {
		names[i] = topic.Name
	}
	configs, err := admin.DescribeTopicConfigs(ctx, names...)
	if err != nil {
		return nil, fmt.Errorf("describe the topics of customer %s: %w", customerID, err)
	}
	for i := range topics {
		described, err := configs.On(topics[i].Name, nil)
		if err == nil {
			err = described.Err
		}
		if err != nil {
			continue
		}
		topics[i].Described = true
		for _, config := range described.Configs {
			value := ""
			if config.Value != nil {
				value = *config.Value
			}
			switch config.Key {
			case "remote.storage.enable":
				topics[i].Tiered = value == "true"
			case "cleanup.policy":
				topics[i].CleanupPolicy = value
			case "retention.ms":
				if ms, err := strconv.ParseInt(value, 10, 64); err == nil && ms >= 0 {
					topics[i].RetentionMs = &ms
				}
			case "max.message.bytes":
				if n, err := strconv.ParseInt(value, 10, 64); err == nil {
					topics[i].MaxMessageBytes = n
				}
			}
		}
	}
	return topics, nil
}

// AdminCredentials implements Clusters.
func (k KubeClusters) AdminCredentials(ctx context.Context, customerID string) (string, error) {
	jaas, err := k.secretValue(ctx, customerID, provisioning.AdminUser, "sasl.jaas.config")
	if err != nil {
		return "", err
	}
	if jaas == "" {
		return "", fmt.Errorf("customer %s: the admin user has no credentials yet: %w", customerID, clusters.ErrNotReady)
	}
	return jaas, nil
}

// ListenerCA implements Clusters.
func (k KubeClusters) ListenerCA(ctx context.Context, customerID string) (string, error) {
	ca, err := k.secretValue(ctx, customerID, provisioning.ExternalListenerSecret, "ca.crt")
	if errors.Is(err, clusters.ErrNotReady) {
		return "", nil
	}
	return strings.TrimSpace(ca), err
}

// secretValue returns one key of a Secret in the customer's namespace.
func (k KubeClusters) secretValue(ctx context.Context, customerID, name, key string) (string, error) {
	data, _, err := KubeSecrets{Client: k.Client}.Get(ctx, provisioning.Spec{CustomerID: customerID}.Namespace(), name)
	if errors.Is(err, clusters.ErrNotFound) {
		return "", fmt.Errorf("customer %s: secret %s is missing: %w", customerID, name, clusters.ErrNotReady)
	}
	if err != nil {
		return "", err
	}
	return string(data[key]), nil
}

// KubeSecrets implements clusters.Secrets with the Kubernetes API.
type KubeSecrets struct {
	Client client.Reader
}

var _ clusters.Secrets = KubeSecrets{}

// Get implements clusters.Secrets.
func (k KubeSecrets) Get(ctx context.Context, namespace, name string) (map[string][]byte, string, error) {
	var secret corev1.Secret
	err := k.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &secret)
	if apierrors.IsNotFound(err) {
		return nil, "", clusters.ErrNotFound
	}
	if err != nil {
		return nil, "", fmt.Errorf("get secret %s/%s: %w", namespace, name, err)
	}
	return secret.Data, secret.ResourceVersion, nil
}

// Load implements Clusters.
func (k KubeClusters) Load(ctx context.Context, customerID string) (topics.Cluster, error) {
	// Current metadata, so that the guardrails see the topics created a
	// moment ago.
	metadata, err := k.Kafka.Metadata(ctx, customerID)
	if err != nil {
		return topics.Cluster{}, fmt.Errorf("read the metadata of customer %s: %w", customerID, err)
	}
	load := topics.Cluster{Brokers: len(metadata.Brokers)}
	for _, topic := range metadata.Topics {
		if topic.Topic == nil || topic.ErrorCode != 0 {
			continue
		}
		load.Topics = append(load.Topics, *topic.Topic)
		for _, partition := range topic.Partitions {
			load.Replicas += len(partition.Replicas)
		}
	}
	return load, nil
}

// CreateTopic implements Clusters.
func (k KubeClusters) CreateTopic(ctx context.Context, customerID string, topic topics.Topic) error {
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return err
	}
	configs := make(map[string]*string, len(topic.Configs))
	for key, value := range topic.Configs {
		configs[key] = &value
	}
	created, err := admin.CreateTopic(ctx, topic.Partitions, topic.ReplicationFactor, configs, topic.Name)
	if err == nil {
		err = created.Err
	}
	switch {
	case errors.Is(err, kerr.TopicAlreadyExists):
		return fmt.Errorf("topic %s: %w", topic.Name, ErrTopicExists)
	case err != nil:
		return fmt.Errorf("create topic %s of customer %s: %w (%s)", topic.Name, customerID, err, created.ErrMessage)
	}
	return nil
}

// DeleteTopic implements Clusters.
func (k KubeClusters) DeleteTopic(ctx context.Context, customerID, name string) error {
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return err
	}
	deleted, err := admin.DeleteTopic(ctx, name)
	if err == nil {
		err = deleted.Err
	}
	switch {
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		return fmt.Errorf("topic %s: %w", name, ErrNoSuchTopic)
	case err != nil:
		return fmt.Errorf("delete topic %s of customer %s: %w (%s)", name, customerID, err, deleted.ErrMessage)
	}
	return nil
}

// AlterTopic implements Clusters.
func (k KubeClusters) AlterTopic(ctx context.Context, customerID, name string, alteration topics.Alteration) (topics.Alteration, error) {
	var applied topics.Alteration
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return applied, err
	}
	fail := func(what string, err error, message string) (topics.Alteration, error) {
		switch {
		case errors.Is(err, kerr.UnknownTopicOrPartition):
			return applied, fmt.Errorf("topic %s: %w", name, ErrNoSuchTopic)
		case errors.Is(err, kerr.InvalidPartitions):
			// It got partitions meanwhile, such as from another admin.
			return applied, fmt.Errorf("topic %s: %w (%s)", name, ErrTopicChanged, message)
		}
		return applied, fmt.Errorf("%s of topic %s of customer %s: %w (%s)", what, name, customerID, err, message)
	}
	if len(alteration.Set) > 0 || len(alteration.Remove) > 0 {
		configs := make([]kadm.AlterConfig, 0, len(alteration.Set)+len(alteration.Remove))
		for _, key := range slices.Sorted(maps.Keys(alteration.Set)) {
			configs = append(configs, kadm.AlterConfig{Op: kadm.SetConfig, Name: key, Value: ptr.To(alteration.Set[key])})
		}
		for _, key := range alteration.Remove {
			configs = append(configs, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: key})
		}
		altered, err := admin.AlterTopicConfigs(ctx, configs, name)
		response, onErr := altered.On(name, nil)
		if err = cmp.Or(err, onErr, response.Err); err != nil {
			return fail("change the configs", err, response.ErrMessage)
		}
		applied.Set, applied.Remove = alteration.Set, alteration.Remove
	}
	if alteration.Partitions > 0 {
		updated, err := admin.UpdatePartitions(ctx, alteration.Partitions, name)
		response, onErr := updated.On(name, nil)
		if err = cmp.Or(err, onErr, response.Err); err != nil {
			return fail("add partitions", err, response.ErrMessage)
		}
		applied.Partitions = alteration.Partitions
	}
	return applied, nil
}

// consumerGroupTypes are the groups that commit offsets: classic consumer
// groups and KIP-848 ones.
var consumerGroupTypes = []string{"classic", "consumer"}

// TopicConsumerGroups implements Clusters.
func (k KubeClusters) TopicConsumerGroups(ctx context.Context, customerID, topic string) ([]string, error) {
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return nil, err
	}
	listed, err := admin.ListGroupsByType(ctx, consumerGroupTypes)
	if err != nil {
		return nil, fmt.Errorf("list the consumer groups of customer %s: %w", customerID, err)
	}
	if len(listed) == 0 {
		return []string{}, nil
	}
	offsets := admin.FetchManyOffsets(ctx, listed.Groups()...)
	groups := []string{}
	for group, fetched := range offsets {
		if fetched.Err == nil && len(fetched.Fetched[topic]) > 0 {
			groups = append(groups, group)
		}
	}
	slices.Sort(groups)
	return groups, nil
}

// TopicStarts implements Clusters.
func (k KubeClusters) TopicStarts(ctx context.Context, customerID string, topics []string) (map[string]int64, error) {
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return nil, err
	}
	listed, err := admin.ListStartOffsets(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("list the start offsets of customer %s's topics: %w", customerID, err)
	}
	starts := map[string]int64{}
	for _, topic := range topics {
		if start, ok := listed.Lookup(topic, 0); ok && start.Err == nil {
			starts[topic] = start.Offset
		}
	}
	return starts, nil
}

// ConsumerGroups implements Clusters: classic groups through
// DescribeGroups, KIP-848 ones through ConsumerGroupDescribe.
func (k KubeClusters) ConsumerGroups(ctx context.Context, customerID string) ([]ConsumerGroup, error) {
	admin, err := k.Kafka.Admin(ctx, customerID)
	if err != nil {
		return nil, err
	}
	var groups []ConsumerGroup
	for _, kind := range consumerGroupTypes {
		listed, err := admin.ListGroupsByType(ctx, []string{kind})
		if err != nil {
			return nil, fmt.Errorf("list the %s groups of customer %s: %w", kind, customerID, err)
		}
		if len(listed) == 0 {
			continue
		}
		if kind == "classic" {
			described, err := admin.DescribeGroups(ctx, listed.Groups()...)
			if err != nil {
				return nil, fmt.Errorf("describe the groups of customer %s: %w", customerID, err)
			}
			for _, group := range described {
				if group.Err != nil {
					// Its coordinator is loading or moving: it is described
					// next time, rather than as a group without members now.
					continue
				}
				g := ConsumerGroup{Name: group.Group, State: group.State}
				for _, member := range group.Members {
					m := GroupMember{ClientID: member.ClientID, Assigned: map[string]int{}}
					if assigned, ok := member.Assigned.AsConsumer(); ok {
						for _, topic := range assigned.Topics {
							m.Assigned[topic.Topic] += len(topic.Partitions)
						}
					}
					g.Members = append(g.Members, m)
				}
				groups = append(groups, g)
			}
			continue
		}
		described, err := admin.DescribeConsumerGroups(ctx, listed.Groups()...)
		if err != nil {
			return nil, fmt.Errorf("describe the consumer groups of customer %s: %w", customerID, err)
		}
		for _, group := range described {
			if group.Err != nil {
				continue
			}
			g := ConsumerGroup{Name: group.Group, State: group.State}
			for _, member := range group.Members {
				m := GroupMember{ClientID: member.ClientID, Assigned: map[string]int{}}
				for topic, partitions := range member.Assignment {
					m.Assigned[topic] += len(partitions)
				}
				g.Members = append(g.Members, m)
			}
			groups = append(groups, g)
		}
	}
	slices.SortFunc(groups, func(a, b ConsumerGroup) int { return strings.Compare(a.Name, b.Name) })
	return groups, nil
}
