package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The phases of a CustomSource.
const (
	CustomSourcePending  = "Pending"
	CustomSourceReady    = "Ready"
	CustomSourceDeleting = "Deleting"
)

// CustomSourceFinalizer holds a deleted CustomSource until its Kafka user is
// gone.
const CustomSourceFinalizer = "changeport.io/custom-source"

// RotatePasswordAnnotation asks for a new password for a custom source's
// user: an RFC 3339 time, after which the user's password must have been
// made.
const RotatePasswordAnnotation = "changeport.io/rotate-password" //nolint:gosec // G101: an annotation's name, not a credential

// The reasons of a CustomSource's Ready condition.
const (
	CustomSourceReasonReady = "Ready"
	// CustomSourceReasonStarting: Changeport's own users for the customer's
	// sources, which the first source brings, are not made yet.
	CustomSourceReasonStarting = "Starting"
	// CustomSourceReasonWaitingForUser: the user's Secret is not written yet.
	CustomSourceReasonWaitingForUser = "WaitingForUser"
	// CustomSourceReasonRotatingPassword: the old password is gone, and the
	// new one not written yet.
	CustomSourceReasonRotatingPassword = "RotatingPassword"
	// CustomSourceReasonWaitingForRegistry: a registry gateway that takes
	// connections does not know the source's user, its password or a topic
	// yet, and would refuse its programs.
	CustomSourceReasonWaitingForRegistry = "WaitingForRegistry"
	// CustomSourceReasonTopicRefused: a topic cannot join, as the message
	// says.
	CustomSourceReasonTopicRefused = "TopicRefused"
	// CustomSourceReasonUnreachable: Kafka or the schema registry did not
	// answer the controller.
	CustomSourceReasonUnreachable = "Unreachable"
	CustomSourceReasonDeleting    = "Deleting"
)

// MaxCustomSourceTopics is how many topics a custom source may write.
const MaxCustomSourceTopics = 50

// CustomSourceSpec is what a custom source may write.
type CustomSourceSpec struct {
	// ID tells a source from an earlier one of the same name. The console
	// chooses it, and it cannot change.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]{6}$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the ID cannot change"
	ID string `json:"id"`

	// Topics are the topics the source's programs write. Several sources
	// may write one topic.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:items:MaxLength=200
	// +kubebuilder:validation:items:Pattern=`^[a-zA-Z0-9._-]+$`
	// +kubebuilder:validation:items:XValidation:rule="self != '.' && self != '..'",message=". and .. are not topic names"
	// +kubebuilder:validation:items:XValidation:rule="!['_', 'changeport', 'strimzi', 'connect-'].exists(prefix, self.lowerAscii().startsWith(prefix))",message="topics starting with _, changeport, strimzi or connect- are reserved for the platform"
	// +listType=set
	Topics []string `json:"topics"`
}

// CustomSourceStatus is how far a custom source is.
type CustomSourceStatus struct {
	// ObservedGeneration is the generation of the source the status
	// describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is Pending, Ready or Deleting.
	// +kubebuilder:validation:Enum=Pending;Ready;Deleting
	// +optional
	Phase string `json:"phase,omitempty"`

	// User is the source's Kafka user, whose Secret holds its password.
	// +optional
	User string `json:"user,omitempty"`

	// PasswordRotation is the last value of RotatePasswordAnnotation the
	// controller acted on.
	// +optional
	PasswordRotation string `json:"passwordRotation,omitempty"`

	// PasswordRotatedAt is when the password asked for last was made.
	// +optional
	PasswordRotatedAt *metav1.Time `json:"passwordRotatedAt,omitempty"`

	// Topics are the topics that joined the source, by name.
	// +listType=map
	// +listMapKey=name
	// +optional
	Topics []CustomSourceTopic `json:"topics,omitempty"`

	// Conditions say what the source waits for.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// CustomSourceTopic is a topic that joined a custom source.
type CustomSourceTopic struct {
	Name string `json:"name"`

	// JoinedAt is each partition's end offset when the topic joined: what
	// the source wrote starts there.
	// +listType=map
	// +listMapKey=partition
	JoinedAt []PartitionOffset `json:"joinedAt"`
}

// PartitionOffset is an offset in a partition of a topic.
type PartitionOffset struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

// CustomSource is a customer's own program that writes topics, made known
// to Changeport (docs/custom-sources.md): it gets a Kafka user of its own,
// which may write only its topics, and its topics' schemas are held to
// rules. It lives in the customer's namespace; its name follows the rules of
// a PostgresSource's, and no source of either kind shares it.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=customsource
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="User",type=string,JSONPath=`.status.user`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 40 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="the name is at most 40 lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit"
// +kubebuilder:validation:XValidation:rule="!self.metadata.name.startsWith('changeport') && !self.metadata.name.startsWith('strimzi') && !self.metadata.name.startsWith('connect-')",message="names starting with changeport, strimzi or connect- are reserved for the platform"
type CustomSource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CustomSourceSpec   `json:"spec"`
	Status CustomSourceStatus `json:"status,omitempty"`
}

// CustomSourceList is a list of CustomSources.
//
// +kubebuilder:object:root=true
type CustomSourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CustomSource `json:"items"`
}
