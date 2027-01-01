package provisioning

import (
	"bytes"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

//go:embed templates/customer-cluster.yaml.tmpl
var templates embed.FS

// clusterTemplate quotes values that stand alone as YAML scalars with
// "quote": a customer ID such as "true", "no" or "null" would otherwise be
// read as a boolean or null. "json" writes a map as a JSON object, which
// YAML reads as it is, and "jvmFlags" -XX options as a JVM's flags.
var clusterTemplate = template.Must(
	template.New("customer-cluster.yaml.tmpl").
		Option("missingkey=error").
		Funcs(template.FuncMap{"quote": strconv.Quote, "json": toJSON, "jvmFlags": jvmFlags}).
		ParseFS(templates, "templates/customer-cluster.yaml.tmpl"),
)

func toJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	return string(b), err
}

// jvmFlags writes -XX options as the JVM takes them, in the order of their
// names, as Strimzi does: true and false switch an option on and off.
func jvmFlags(options map[string]string) string {
	flags := make([]string, 0, len(options))
	for _, name := range slices.Sorted(maps.Keys(options)) {
		switch value := options[name]; value {
		case "true":
			flags = append(flags, "-XX:+"+name)
		case "false":
			flags = append(flags, "-XX:-"+name)
		default:
			flags = append(flags, "-XX:"+name+"="+value)
		}
	}
	return strings.Join(flags, " ")
}

type templateValues struct {
	Tenant          string
	Namespace       string
	ClusterName     string
	NodePoolName    string
	ManagedBy       string
	KafkaVersion    string
	MetadataVersion string
	ZoneTopologyKey string
	Profile         Profile
	Platform        Platform

	Domain             string
	BrokerHostTemplate string
	// BootstrapAnnotations and BrokerAnnotations are the load balancer
	// Services' annotations: the platform's, plus the public name that
	// external-dns publishes.
	BootstrapAnnotations   map[string]string
	BrokerAnnotations      map[string]string
	ExternalPort           int
	ExternalListenerSecret string
	AdminUser              string
	AgentUser              string
	EventsURL              string
	MetricsNamespace       string
	ConsoleUser            string
	TailUser               string
	OffsetsUser            string
	InternalPort           int
	// ConsoleNamespace, ConsoleServiceAccount and ConsoleSecrets let the
	// console read the Secrets it needs, by name.
	ConsoleNamespace      string
	ConsoleServiceAccount string
	ConsoleSecrets        []string
	ClusterCASecret       string

	// DedicatedNodePool names the customer's NodePool and NodeClass;
	// DedicatedNodeCPULimit caps the NodePool at one node per broker, one for
	// the CDC runtime when there is one, plus one for replacing a node before
	// the old one goes.
	DedicatedNodePool     string
	DedicatedNodeCPULimit int

	TieredStoragePrefix string

	// QuotaWindowSamples is how many one-second samples the brokers' rates
	// of users with a quota span, QuotaWindow.
	QuotaWindowSamples int

	// DeletionProtectionLabel labels the namespace when DeletionProtection
	// is set.
	DeletionProtection      bool
	DeletionProtectionLabel string

	// CustomSources are the custom sources that have a user, the ones not
	// being deleted.
	CustomSources []customSourceValues
	// CustomSourceTopics are the topics of every custom source, deleted or
	// not, which only the sources write.
	CustomSourceTopics []customTopicValues

	// Runtime is the runtime of the customer's sources; nil when the
	// template renders none.
	Runtime *runtimeValues
}

// customSourceWrites are the topics a custom source's user may write: those
// of its topics under no Postgres source's prefix, which are that source's
// alone. The console refuses such a topic before the source exists, and the
// custom source controller refuses it to join, but a Postgres source made
// meanwhile may still take its prefix.
func (s Spec) customSourceWrites(source CustomSource) []string {
	postgres := make([]string, len(s.Sources))
	for i, other := range s.Sources {
		postgres[i] = other.Name
	}
	return CustomSourceWrites(source.Topics, postgres)
}

// CustomSourceWrites are those of a custom source's topics under none of the
// named Postgres sources' prefixes.
func CustomSourceWrites(topics, postgres []string) []string {
	return slices.DeleteFunc(slices.Clone(topics), func(topic string) bool {
		return slices.ContainsFunc(postgres, func(name string) bool { return strings.HasPrefix(topic, name+".") })
	})
}

// customTopicsLanded are the topics the custom sources' destinations
// deliver that their sources write, sorted, each once.
func (s Spec) customTopicsLanded() []string {
	var topics []string
	for _, destination := range s.Destinations {
		i := slices.IndexFunc(s.CustomSources, func(source CustomSource) bool { return source.Name == destination.CustomSource })
		if destination.CustomSource == "" || i < 0 || s.CustomSources[i].Deleting {
			continue
		}
		writes := s.customSourceWrites(s.CustomSources[i])
		for _, topic := range destination.Topics {
			if slices.Contains(writes, topic) {
				topics = append(topics, topic)
			}
		}
	}
	slices.Sort(topics)
	return slices.Compact(topics)
}

// customTopicValues are the template's values for a custom source's
// topic: Landed while a destination lands it, which adding partitions would
// break, as they move keys (docs/custom-sources.md, Partitions).
type customTopicValues struct {
	Name   string
	Landed bool
}

// customSourceValues are the template's values for a custom source's user.
type customSourceValues struct {
	Name   string
	User   string
	Topics []string
}

// runtimeValues are the template's values for the runtime of a customer's
// sources (docs/cdc.md): the schema registry, its gateway and the Snowflake
// sink, and the Kafka Connect worker of the Postgres CDC sources.
type runtimeValues struct {
	// Connect is true when the template renders the Kafka Connect worker,
	// for Postgres CDC sources.
	Connect              bool
	Sources              []Source
	PartLabel            string
	Part                 string
	ConnectCluster       string
	ConnectUser          string
	ConnectSourcesSecret string
	Registry             string
	RegistryUser         string
	RegistryPort         int
	RegistryImage        string
	RegistryURL          string
	// PrivateRanges are the address ranges the Connect worker may not reach
	// outside its namespace: everything but the internet.
	PrivateRanges []string
	// KubernetesAPI are the API server's addresses as CIDRs of one address,
	// with their ports, which the Connect worker may reach.
	KubernetesAPI []apiEndpoint
	// RegistryManagementPort serves the registry's health checks.
	RegistryManagementPort int
	// SnapshotChunkSize is how many rows a snapshot copies at a time.
	SnapshotChunkSize int
	// RegistryGatewayPort is the registry gateway's public port.
	RegistryGatewayPort int
	// Gateway is the registry gateway, when the platform has its image.
	Gateway *gatewayValues
	// Sink is the Snowflake sink, when the customer has destinations and
	// the platform has its image.
	Sink *sinkValues
	// CustomSourcePart and SourceLabel label what the template renders for
	// custom sources.
	CustomSourcePart string
	SourceLabel      string
	// CustomSourceByteRate is each custom source's quota.
	CustomSourceByteRate int
	// SourcesUser is the custom source controller's user.
	SourcesUser string
	// TransactionsUser is the transactions controller's user.
	TransactionsUser string
}

// sinkValues are the template's values for the Snowflake sink.
type sinkValues struct {
	Name  string
	Image string
	// KeySecrets are the destinations' key Secrets, the only Secrets the
	// sink may read.
	KeySecrets []string
	// Sources are the sources the destinations deliver, of those the
	// customer has, whose topics the sink may read.
	Sources []string
	// Topics are the custom sources' topics the destinations deliver, of
	// those the sources write, which the sink may read.
	Topics []string
	// GroupPrefix prefixes the destinations' consumer groups.
	GroupPrefix string
	// DatabasePorts are the ports of the databases of Sources, whose rows
	// the sink counts.
	DatabasePorts []int
}

// gatewayValues are the template's values for the registry gateway.
type gatewayValues struct {
	Name        string
	Image       string
	Host        string
	Annotations map[string]string
	// Sources are the customer's sources, comma-separated, whose schemas
	// customers may not change.
	Sources string
	// CustomSources are the custom sources whose users the gateway lets in.
	CustomSources []gatewayCustomSource
}

// gatewayCustomSource is a custom source the registry gateway lets in: its
// user's Secret is mounted at Directory, and Flag tells the gateway of it.
type gatewayCustomSource struct {
	Name      string
	User      string
	Directory string
	Flag      string
}

// customSourceMounts holds the gateway's mounts of the custom sources'
// passwords, one directory per source.
const customSourceMounts = "/etc/changeport/custom-sources"

// apiEndpoint is an address of the Kubernetes API server.
type apiEndpoint struct {
	CIDR string
	Port uint16
}

// registryManagementPort is where Apicurio Registry, a Quarkus application,
// serves its health checks.
const registryManagementPort = 9000

// privateRanges are the IPv4 ranges that are not on the internet, which the
// Connect worker's NetworkPolicy keeps it from: the cluster's own networks,
// the cloud's metadata service, and the ranges cdc.Public refuses.
var privateRanges = []string{
	"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
	"192.0.0.0/24", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3",
}

// RenderYAML renders the customer cluster template for spec.
func RenderYAML(spec Spec) ([]byte, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	var runtime *runtimeValues
	nodes := spec.Profile.Replicas + 1
	if spec.Registry() {
		runtime = &runtimeValues{
			Connect:                spec.CDC(),
			Sources:                spec.Sources,
			PartLabel:              PartLabel,
			Part:                   PartCDC,
			ConnectCluster:         ConnectCluster,
			ConnectUser:            ConnectUser,
			ConnectSourcesSecret:   ConnectSourcesSecret,
			Registry:               Registry,
			RegistryUser:           RegistryUser,
			RegistryPort:           RegistryPort,
			RegistryImage:          spec.Platform.RegistryImage,
			RegistryURL:            spec.RegistryURL(),
			PrivateRanges:          privateRanges,
			RegistryManagementPort: registryManagementPort,
			SnapshotChunkSize:      SnapshotChunkSize,
			RegistryGatewayPort:    RegistryGatewayPort,
			CustomSourcePart:       PartCustomSource,
			SourceLabel:            SourceLabel,
			CustomSourceByteRate:   customSourceByteRate,
			SourcesUser:            SourcesUser,
			TransactionsUser:       TransactionsUser,
		}
		if image := spec.Platform.RegistryGatewayImage; image != "" {
			names := make([]string, len(spec.Sources))
			for i, source := range spec.Sources {
				names[i] = source.Name
			}
			annotations := loadBalancerAnnotations(spec.Platform, spec.RegistryHost())
			maps.Copy(annotations, spec.Platform.LoadBalancer.ClientAddressAnnotations)
			runtime.Gateway = &gatewayValues{
				Name: RegistryGateway, Image: image, Host: spec.RegistryHost(), Annotations: annotations,
				Sources: strings.Join(names, ","),
			}
			for _, source := range spec.CustomSources {
				if source.Deleting {
					continue
				}
				directory := customSourceMounts + "/" + source.Name
				runtime.Gateway.CustomSources = append(runtime.Gateway.CustomSources, gatewayCustomSource{
					Name: source.Name, User: CustomSourceUser(source.Name), Directory: directory,
					Flag: strings.Join([]string{source.Name, CustomSourceUser(source.Name), directory + "/password", strings.Join(spec.customSourceWrites(source), ",")}, ":"),
				})
			}
		}
		if spec.Sink() {
			runtime.Sink = &sinkValues{Name: Sink, Image: spec.Platform.SinkImage, GroupPrefix: SinkGroupPrefix}
			for _, destination := range spec.Destinations {
				runtime.Sink.KeySecrets = append(runtime.Sink.KeySecrets, v1alpha1.SnowflakeKeySecretPrefix+destination.Name)
			}
			for _, source := range spec.Sources {
				if slices.ContainsFunc(spec.Destinations, func(d Destination) bool { return d.Source == source.Name }) {
					runtime.Sink.Sources = append(runtime.Sink.Sources, source.Name)
					if source.Connector != nil {
						runtime.Sink.DatabasePorts = append(runtime.Sink.DatabasePorts, source.Connector.Port)
					}
				}
			}
			slices.Sort(runtime.Sink.DatabasePorts)
			runtime.Sink.DatabasePorts = slices.Compact(runtime.Sink.DatabasePorts)
			runtime.Sink.Topics = spec.customTopicsLanded()
		}
		for _, endpoint := range spec.KubernetesAPI {
			prefix := netip.PrefixFrom(endpoint.Addr(), endpoint.Addr().BitLen())
			runtime.KubernetesAPI = append(runtime.KubernetesAPI, apiEndpoint{CIDR: prefix.String(), Port: endpoint.Port()})
		}
		// The Connect worker and the registry share a node of their own.
		nodes++
	}
	var customSources []customSourceValues
	var customTopics []string
	for _, source := range spec.CustomSources {
		customTopics = append(customTopics, source.Topics...)
		if !source.Deleting {
			customSources = append(customSources, customSourceValues{Name: source.Name, User: CustomSourceUser(source.Name), Topics: spec.customSourceWrites(source)})
		}
	}
	slices.Sort(customTopics)
	landed := spec.customTopicsLanded()
	var customTopicsValues []customTopicValues
	for _, topic := range slices.Compact(customTopics) {
		customTopicsValues = append(customTopicsValues, customTopicValues{Name: topic, Landed: slices.Contains(landed, topic)})
	}
	var buf bytes.Buffer
	err := clusterTemplate.Execute(&buf, templateValues{
		Tenant:          spec.CustomerID,
		Namespace:       spec.Namespace(),
		ClusterName:     spec.ClusterName(),
		NodePoolName:    nodePoolName,
		ManagedBy:       ManagedBy,
		KafkaVersion:    KafkaVersion,
		MetadataVersion: MetadataVersion,
		ZoneTopologyKey: zoneTopologyKey,
		Profile:         spec.Profile,
		Platform:        spec.Platform,

		QuotaWindowSamples: int(QuotaWindow / time.Second),

		Domain:                 spec.Domain(),
		BrokerHostTemplate:     spec.BrokerHostTemplate(),
		BootstrapAnnotations:   loadBalancerAnnotations(spec.Platform, spec.BootstrapHost()),
		BrokerAnnotations:      loadBalancerAnnotations(spec.Platform, spec.BrokerHostTemplate()),
		ExternalPort:           ExternalPort,
		ExternalListenerSecret: ExternalListenerSecret,
		AdminUser:              AdminUser,
		AgentUser:              AgentUser,
		EventsURL:              EventsURL,
		MetricsNamespace:       MetricsNamespace,
		ConsoleUser:            ConsoleUser,
		TailUser:               TailUser,
		OffsetsUser:            OffsetsUser,
		InternalPort:           InternalPort,

		ConsoleNamespace:      ConsoleNamespace,
		ConsoleServiceAccount: ConsoleServiceAccount,
		ConsoleSecrets:        spec.ConsoleSecrets(),
		ClusterCASecret:       spec.ClusterCASecret(),

		DedicatedNodePool:     spec.DedicatedNodePool(),
		DedicatedNodeCPULimit: nodes * spec.Profile.NodeCPUs,

		TieredStoragePrefix: spec.TieredStoragePrefix(),

		DeletionProtection:      spec.DeletionProtection,
		DeletionProtectionLabel: DeletionProtectionLabel,

		CustomSources:      customSources,
		CustomSourceTopics: customTopicsValues,

		Runtime: runtime,
	})
	if err != nil {
		return nil, fmt.Errorf("render customer cluster template: %w", err)
	}
	return buf.Bytes(), nil
}

// externalDNSHostname is the annotation external-dns publishes a Service's
// address under.
const externalDNSHostname = "external-dns.alpha.kubernetes.io/hostname"

func loadBalancerAnnotations(platform Platform, hostname string) map[string]string {
	annotations := map[string]string{externalDNSHostname: hostname}
	maps.Copy(annotations, platform.LoadBalancer.Annotations)
	return annotations
}

// Render renders the customer cluster template for spec into Kubernetes
// objects, in the order they must be applied.
func Render(spec Spec) ([]*unstructured.Unstructured, error) {
	rendered, err := RenderYAML(spec)
	if err != nil {
		return nil, err
	}
	decoder := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(rendered), 4096)
	var objects []*unstructured.Unstructured
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(&obj.Object); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("decode rendered customer cluster template: %w", err)
		}
		if len(obj.Object) == 0 {
			continue
		}
		objects = append(objects, obj)
	}
	return objects, nil
}
