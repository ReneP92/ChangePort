package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// AlertSettingsName is the name of a customer's one AlertSettings, in its
// namespace.
const AlertSettingsName = "alerts"

// AlertReceiverSecretType is the type of the Secrets the console writes a
// receiver's secret into, once, under AlertReceiverKey.
const AlertReceiverSecretType = "changeport.io/alert-receiver"

// AlertReceiverKey is the key of a receiver's secret in its Secret: the Slack
// webhook URL, the PagerDuty routing key or the webhook URL.
const AlertReceiverKey = "value"

// ConsumerLagAlert is the alert on a consumer group that falls behind.
type ConsumerLagAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Seconds is how far behind a group may fall, as the age of the oldest
	// message it has not consumed.
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=600
	// +optional
	Seconds int64 `json:"seconds"`
}

// ConsumerStuckAlert is the alert on a consumer group that stopped committing
// while its topic grows.
type ConsumerStuckAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Seconds is how long a group may go without committing while messages
	// wait for it.
	// +kubebuilder:validation:Minimum=300
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=900
	// +optional
	Seconds int64 `json:"seconds"`
}

// ThrottlingAlert is the alert on clients the brokers throttle.
type ThrottlingAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Milliseconds is the longest a client may be throttled for at a time.
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=60000
	// +kubebuilder:default=100
	// +optional
	Milliseconds int64 `json:"milliseconds"`
}

// ErrorsAlert is the alert on failing requests: the brokers' failed requests
// per topic, and the clients' own failed records.
type ErrorsAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Percent is the share of requests or records that may fail.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +kubebuilder:default=5
	// +optional
	Percent int64 `json:"percent"`
}

// SourceBehindAlert is the alert on a Postgres source whose changes reach
// Kafka late.
type SourceBehindAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Seconds is how long ago in its database the changes a source writes
	// may have happened.
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=900
	// +optional
	Seconds int64 `json:"seconds"`
}

// SourceRetainedWALAlert is the alert on a Postgres source whose replication
// slot keeps a lot of WAL in a database without max_slot_wal_keep_size,
// which has no limit to measure against.
type SourceRetainedWALAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Gigabytes is how much WAL a slot may keep, in GB (10^9 bytes).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=10000
	// +kubebuilder:default=20
	// +optional
	Gigabytes int64 `json:"gigabytes"`
}

// SourceSlotFillingAlert is the alert on a Postgres source whose replication
// slot keeps a share of the WAL its database's max_slot_wal_keep_size
// allows; past the limit, the database invalidates the slot.
type SourceSlotFillingAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`

	// Percent is the share of the limit a slot may keep.
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=95
	// +kubebuilder:default=50
	// +optional
	Percent int64 `json:"percent"`
}

// SourceSchemaChangeAlert is the alert on a Postgres source whose tables
// changed in a way that breaks their topics' consumers.
type SourceSchemaChangeAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
}

// SourceNumbersLeftOutAlert is the alert on a Postgres source whose tables
// have numbers that cannot be written, such as NaN.
type SourceNumbersLeftOutAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
}

// DestinationBehindAlert is the alert on a Snowflake destination's table
// that has not caught up with its source for longer than its destination's
// pace allows.
type DestinationBehindAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
	// Seconds is how much longer than its destination's pace a table may go
	// without catching up with everything its source sent.
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=1800
	// +optional
	Seconds int64 `json:"seconds"`
}

// DestinationStreamBehindAlert is the alert on a streaming Snowflake
// destination whose table, or the Postgres source it follows, is behind.
type DestinationStreamBehindAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
	// Seconds is how old the oldest change a table waits for may be.
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:default=60
	// +optional
	Seconds int64 `json:"seconds"`
}

// DestinationStoppedAlert is the alert on a Snowflake destination's table
// that stopped, as when the destination's account no longer lets the sink
// in, or a change cannot land.
type DestinationStoppedAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
}

// DestinationRowCountsAlert is the alert on a Snowflake destination whose
// tables hold fewer or more rows than their Postgres source.
type DestinationRowCountsAlert struct {
	// Enabled turns the alert on.
	// +kubebuilder:default=true
	// +optional
	Enabled bool `json:"enabled"`
}

// AlertReceiver is where else a customer's alerts go: a write-once Secret of
// type AlertReceiverSecretType in the customer's namespace, which the
// console writes and only the provisioner reads.
type AlertReceiver struct {
	// Secret names the Secret, which holds the receiver's secret under
	// AlertReceiverKey.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^alert-receiver-[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Secret string `json:"secret"`

	// Hint shows customers which receiver it is without the secret, such as
	// the webhook's host.
	// +kubebuilder:validation:MaxLength=200
	// +optional
	Hint string `json:"hint,omitempty"`
}

// AlertReceivers are where a customer's alerts go besides the console.
type AlertReceivers struct {
	// Slack posts to a Slack incoming webhook.
	// +optional
	Slack *AlertReceiver `json:"slack,omitempty"`

	// PagerDuty raises incidents through a PagerDuty Events API v2
	// integration's routing key.
	// +optional
	PagerDuty *AlertReceiver `json:"pagerDuty,omitempty"`

	// Webhook posts Alertmanager's webhook payload to an HTTPS URL.
	// +optional
	Webhook *AlertReceiver `json:"webhook,omitempty"`
}

// AlertSettingsSpec is how a customer's alerts about their own applications
// fire, and where they go (docs/alerts.md).
type AlertSettingsSpec struct {
	// ConsumerLag is the alert on a consumer group that falls behind.
	// +kubebuilder:default={}
	// +optional
	ConsumerLag ConsumerLagAlert `json:"consumerLag"`

	// ConsumerStuck is the alert on a consumer group that stopped committing
	// while its topic grows.
	// +kubebuilder:default={}
	// +optional
	ConsumerStuck ConsumerStuckAlert `json:"consumerStuck"`

	// Throttling is the alert on clients the brokers throttle.
	// +kubebuilder:default={}
	// +optional
	Throttling ThrottlingAlert `json:"throttling"`

	// Errors is the alert on failing requests.
	// +kubebuilder:default={}
	// +optional
	Errors ErrorsAlert `json:"errors"`

	// SourceBehind is the alert on a Postgres source whose changes reach
	// Kafka late.
	// +kubebuilder:default={}
	// +optional
	SourceBehind SourceBehindAlert `json:"sourceBehind"`

	// SourceRetainedWAL is the alert on a Postgres source that keeps a lot
	// of WAL in a database without a limit.
	// +kubebuilder:default={}
	// +optional
	SourceRetainedWAL SourceRetainedWALAlert `json:"sourceRetainedWAL"`

	// SourceSlotFilling is the alert on a Postgres source that keeps a share
	// of its database's limit.
	// +kubebuilder:default={}
	// +optional
	SourceSlotFilling SourceSlotFillingAlert `json:"sourceSlotFilling"`

	// SourceSchemaChange is the alert on a Postgres source whose tables
	// changed in a way that breaks their topics' consumers.
	// +kubebuilder:default={}
	// +optional
	SourceSchemaChange SourceSchemaChangeAlert `json:"sourceSchemaChange"`

	// SourceNumbersLeftOut is the alert on a Postgres source whose tables
	// have numbers that cannot be written, such as NaN.
	// +kubebuilder:default={}
	// +optional
	SourceNumbersLeftOut SourceNumbersLeftOutAlert `json:"sourceNumbersLeftOut"`

	// DestinationBehind is the alert on a Snowflake destination's table
	// that has not caught up with its source for longer than its pace.
	// +kubebuilder:default={}
	// +optional
	DestinationBehind DestinationBehindAlert `json:"destinationBehind"`

	// DestinationStreamBehind is the alert on a streaming Snowflake
	// destination whose table, or the source it follows, is behind.
	// +kubebuilder:default={}
	// +optional
	DestinationStreamBehind DestinationStreamBehindAlert `json:"destinationStreamBehind"`

	// DestinationStopped is the alert on a Snowflake destination's table
	// that stopped.
	// +kubebuilder:default={}
	// +optional
	DestinationStopped DestinationStoppedAlert `json:"destinationStopped"`

	// DestinationRowCounts is the alert on a Snowflake destination whose
	// tables hold fewer or more rows than their Postgres source.
	// +kubebuilder:default={}
	// +optional
	DestinationRowCounts DestinationRowCountsAlert `json:"destinationRowCounts"`

	// Receivers are where the alerts go besides the console.
	// +kubebuilder:default={}
	// +optional
	Receivers AlertReceivers `json:"receivers"`
}

// DefaultAlertSettings are the settings of a customer without AlertSettings,
// as the CRD's defaults fill them in.
var DefaultAlertSettings = AlertSettingsSpec{
	ConsumerLag:   ConsumerLagAlert{Enabled: true, Seconds: 600},
	ConsumerStuck: ConsumerStuckAlert{Enabled: true, Seconds: 900},
	Throttling:    ThrottlingAlert{Enabled: true, Milliseconds: 100},
	Errors:        ErrorsAlert{Enabled: true, Percent: 5},

	SourceBehind:       SourceBehindAlert{Enabled: true, Seconds: 900},
	SourceRetainedWAL:  SourceRetainedWALAlert{Enabled: true, Gigabytes: 20},
	SourceSlotFilling:  SourceSlotFillingAlert{Enabled: true, Percent: 50},
	SourceSchemaChange: SourceSchemaChangeAlert{Enabled: true},

	SourceNumbersLeftOut: SourceNumbersLeftOutAlert{Enabled: true},

	DestinationBehind:  DestinationBehindAlert{Enabled: true, Seconds: 1800},
	DestinationStopped: DestinationStoppedAlert{Enabled: true},

	DestinationRowCounts: DestinationRowCountsAlert{Enabled: true},

	DestinationStreamBehind: DestinationStreamBehindAlert{Enabled: true, Seconds: 60},
}

// AlertSettings are a customer's settings of the alerts about their own
// applications: consumer lag, stuck consumers, throttling and errors, and
// their Postgres sources falling behind, keeping WAL or changing in a way
// that breaks consumers, and their Snowflake
// destinations' tables falling behind or stopping, and where the alerts go
// besides the console. A customer has at most one, named
// alerts, in its namespace; without it the defaults apply.
//
// +kubebuilder:object:root=true
// +kubebuilder:validation:XValidation:rule="self.metadata.name == 'alerts'",message="a customer's alert settings are named alerts"
type AlertSettings struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec AlertSettingsSpec `json:"spec"`
}

// AlertSettingsList is a list of AlertSettings.
//
// +kubebuilder:object:root=true
type AlertSettingsList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AlertSettings `json:"items"`
}
