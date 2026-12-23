package v1alpha1

import (
	"crypto/sha256"
	"encoding/hex"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TopicSchemasSpec names the topic.
type TopicSchemasSpec struct {
	// Topic is a topic that custom sources write.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=249
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the topic cannot change"
	Topic string `json:"topic"`
}

// TopicSchemasStatus is what became of the topic's schemas.
type TopicSchemasStatus struct {
	SchemaHistory `json:",inline"`
}

// TopicSchemas keeps the schema changes of a topic that custom sources write
// (docs/custom-sources.md, Schema-change warnings): one per topic, however
// many sources write it, so that a change warns once and is acknowledged
// once. The custom source controller makes it as the topic joins its first
// source; its own controller deletes it once no source writes the topic. It
// lives in the customer's namespace, under TopicSchemasName of its topic.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:path=topicschemas,singular=topicschemas
// +kubebuilder:printcolumn:name="Topic",type=string,JSONPath=`.spec.topic`
// +kubebuilder:printcolumn:name="Value",type=integer,JSONPath=`.status.schemaVersions.value`
// +kubebuilder:printcolumn:name="Key",type=integer,JSONPath=`.status.schemaVersions.key`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type TopicSchemas struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TopicSchemasSpec   `json:"spec"`
	Status TopicSchemasStatus `json:"status,omitempty"`
}

// TopicSchemasList is a list of TopicSchemas.
//
// +kubebuilder:object:root=true
type TopicSchemasList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TopicSchemas `json:"items"`
}

// TopicSchemasName is the name of a topic's TopicSchemas: a hash, as topics'
// names may hold what resources' may not, such as capitals, which tell
// topics apart.
func TopicSchemasName(topic string) string {
	sum := sha256.Sum256([]byte(topic))
	return "topic-" + hex.EncodeToString(sum[:16])
}
