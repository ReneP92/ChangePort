package v1alpha1

import (
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The ways a SnowflakeDestination lands a deleted row.
const (
	// DeletesMark keeps the row, with its last values, marked
	// _CHANGEPORT_DELETED = TRUE, so that a change older than the delete
	// cannot bring it back (docs/snowflake.md, Deletes).
	DeletesMark = "Mark"
)

// How a destination's tables catch up (SnowflakeDestinationSpec.Mode).
const (
	// ModeBatch catches them up at the destination's pace.
	ModeBatch = "Batch"
	// ModeStreaming catches each up as its changes arrive.
	ModeStreaming = "Streaming"
)

// The phases of a SnowflakeDestination.
const (
	// DestinationPhaseLoading: the first rows of some tables are landing,
	// while the others merge their changes.
	DestinationPhaseLoading = "Loading"
	// DestinationPhaseMerging: every table merges its changes, at the
	// destination's pace.
	DestinationPhaseMerging = "Merging"
)

// The states of a SnowflakeDestination's table. The destination controller
// sets Pending and Refused, and the sink the rest.
const (
	// TablePending: the table waits for the checks and the sink.
	TablePending = "Pending"
	// TableRefused: the table cannot land, as its message says, such as
	// when another table of the destination would share its warehouse
	// table; the sink leaves it alone.
	TableRefused = "Refused"
	// TableCreating: the sink is creating the warehouse table.
	TableCreating = "Creating"
	// TableLoading: the table's first rows are landing.
	TableLoading = "Loading"
	// TableMerging: the table merges its changes.
	TableMerging = "Merging"
	// TableStopped: the sink stopped the table, as its message says, such
	// as when its changes fell behind the topic's retention.
	TableStopped = "Stopped"
)

// ConditionChecked is True when the destination's checks of the customer's
// Snowflake account passed (docs/snowflake.md, The console's checks).
const ConditionChecked = "Checked"

// The reasons of a SnowflakeDestination's Checked condition.
const (
	// DestinationReasonChecking: the checks have not run yet.
	DestinationReasonChecking = "Checking"
	// DestinationReasonPassed: every check passed.
	DestinationReasonPassed = "Passed"
	// DestinationReasonChecksFailed: a check failed; the message is its.
	DestinationReasonChecksFailed = "ChecksFailed"
)

// The reasons of a SnowflakeDestination's Ready condition.
const (
	// DestinationReasonWaitingForSource: the source the destination reads
	// does not exist.
	DestinationReasonWaitingForSource = "WaitingForSource"
	// DestinationReasonRefused: the destination breaks a guardrail, as its
	// message says, such as another destination delivering into its schema.
	DestinationReasonRefused = "Refused"
	// DestinationReasonNotChecked: the checks have not passed; Checked says
	// why.
	DestinationReasonNotChecked = "NotChecked"
	// DestinationReasonStarting: the sink has not started the tables yet.
	DestinationReasonStarting = "Starting"
	// DestinationReasonLoading: the first rows of some tables are landing.
	// Ready is True.
	DestinationReasonLoading = "Loading"
	// DestinationReasonMerging: every table merges its changes. Ready is
	// True.
	DestinationReasonMerging = "Merging"
	// DestinationReasonStopped: the destination is stopped.
	DestinationReasonStopped = "Stopped"
	// DestinationReasonTablesStopped: no table lands; each table's message
	// says why.
	DestinationReasonTablesStopped = "TablesStopped"
)

// CheckRequestAnnotation asks the destination controller to run the
// destination's checks again, such as once the customer has run the setup
// SQL. Its value is the request's time, which status.checks.requestedAt
// then answers.
const CheckRequestAnnotation = "changeport.io/check-requested"

// ResyncRequestAnnotation asks the sink to resync tables of the destination
// (docs/snowflake.md, Resyncing a table): a JSON object of each table's
// schema.name to the request's time. A table's request is new until the
// sink's resync of it, which the table's status.resync then follows, is
// done or failed.
const ResyncRequestAnnotation = "changeport.io/resync-requested"

// RowCheckRequestAnnotation asks the sink to check tables' row counts now
// (docs/snowflake.md, Row counts): a JSON object of each table's schema.name
// to the request's time, which the table's status.rowCheck.requestedAt then
// answers.
const RowCheckRequestAnnotation = "changeport.io/row-check-requested"

// RowCheckKeepsCopy is how long the sink keeps the copy of a warehouse table
// whose row counts differed, from when it found so.
const RowCheckKeepsCopy = 14 * 24 * time.Hour

// The results of a table's row check.
const (
	// RowCheckMatch: Postgres and Snowflake have the same number of rows.
	RowCheckMatch = "Match"
	// RowCheckKnown: they differ by as much as since the table's partitions
	// changed, of which Postgres publishes nothing.
	RowCheckKnown = "Known"
	// RowCheckDiffers: they differ, counted twice.
	RowCheckDiffers = "Differs"
)

// What a table's row check does while it runs.
const (
	// RowCheckCounting: it counts the table for the first time.
	RowCheckCounting = "Counting"
	// RowCheckLanding: it counted Postgres, and waits for the table's next
	// catch-up to count Snowflake.
	RowCheckLanding = "Landing"
	// RowCheckConfirming: the counts differed, and it counts again.
	RowCheckConfirming = "Confirming"
)

// MaxRowCheckRanges is how many ranges of keys a row check's status holds.
const MaxRowCheckRanges = 10

// ResyncStart is the request of a table that starts in place: one whose
// topic no longer holds the source's first copy of its rows, which the
// source copies again.
const ResyncStart = "start"

// The states of a table's resync.
const (
	// ResyncCopying: the source copies the table again, and the copy
	// catches up beside the warehouse table.
	ResyncCopying = "Copying"
	// ResyncDone: the copy replaced the warehouse table's rows.
	ResyncDone = "Done"
	// ResyncFailed: the resync failed, as its message says; it is not
	// tried again until the next request.
	ResyncFailed = "Failed"
)

// SnowflakeKeySecretPrefix starts the name of the Secret that holds a
// destination's private key, SnowflakeKeySecretPrefix + <destination>.
// The destination controller generates the key, and only it and the sink
// read the Secret.
const SnowflakeKeySecretPrefix = "changeport-snowflake-key-"

// SnowflakeKeySecretType is the type of a destination's key Secret.
const SnowflakeKeySecretType = "changeport.io/snowflake-key"

// SnowflakePrivateKeyKey is the key of the private key, in PKCS#8 PEM, in a
// destination's key Secret.
const SnowflakePrivateKeyKey = "private-key.pem"

// SnowflakeDestinationSpec is where in a customer's Snowflake account the
// tables of one of their sources land: a Postgres source's tables, or a
// custom source's topics (docs/custom-sources.md, Landing in Snowflake).
//
// +kubebuilder:validation:XValidation:rule="has(self.source) != has(self.customSource)",message="a destination names one source: source for a Postgres source, or customSource for a custom source"
// +kubebuilder:validation:XValidation:rule="!has(self.source) || (has(self.tables) && !has(self.topics))",message="a Postgres source's destination delivers tables, not topics"
// +kubebuilder:validation:XValidation:rule="!has(self.customSource) || (has(self.topics) && !has(self.tables))",message="a custom source's destination delivers topics, not tables"
// +kubebuilder:validation:XValidation:rule="has(self.source) == has(oldSelf.source) && has(self.customSource) == has(oldSelf.customSource)",message="the source cannot change"
type SnowflakeDestinationSpec struct {
	// ID makes the names the destination leaves in the customer's account
	// unique to it: its user, role and network policy are
	// CHANGEPORT_<NAME>_<ID>, and its offsets tables start with
	// _CHANGEPORT_OFFSETS_<NAME>_<ID>_. The console chooses it, and it
	// cannot change.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]{6}$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the ID cannot change"
	ID string `json:"id"`

	// Source is the PostgresSource in the destination's namespace whose
	// tables it delivers. It cannot change.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the source cannot change"
	// +optional
	Source string `json:"source,omitempty"`

	// CustomSource is the CustomSource in the destination's namespace whose
	// topics it delivers. It cannot change.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=40
	// +kubebuilder:validation:Pattern=`^[a-z]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the source cannot change"
	// +optional
	CustomSource string `json:"customSource,omitempty"`

	// Account is the Snowflake account's identifier, ORGANIZATION-ACCOUNT,
	// as snowflake.NormalizeAccount writes it. It cannot change: the
	// destination's offsets are in the account.
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Z0-9]+-[A-Z0-9_]+$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the account cannot change"
	Account string `json:"account"`

	// Database is the database the tables land in, as snowflake.ObjectName
	// writes it. It cannot change.
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Z_][A-Z0-9_$]*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the database cannot change"
	Database string `json:"database"`

	// Schema is the schema the tables land in, as snowflake.ObjectName
	// writes it. It cannot change: the destination's offsets tables are in it.
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Z_][A-Z0-9_$]*$`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="the schema cannot change"
	Schema string `json:"schema"`

	// Warehouse is the warehouse that loads and merges the tables, as
	// snowflake.ObjectName writes it.
	// +kubebuilder:validation:MaxLength=255
	// +kubebuilder:validation:Pattern=`^[A-Z_][A-Z0-9_$]*$`
	Warehouse string `json:"warehouse"`

	// Tables are the Postgres source's tables the destination delivers,
	// each into a warehouse table of its own.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=200
	// +listType=map
	// +listMapKey=schema
	// +listMapKey=name
	// +optional
	Tables []PostgresTable `json:"tables,omitempty"`

	// Topics are the custom source's topics the destination delivers, each
	// into a warehouse table named after it.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	// +kubebuilder:validation:items:MaxLength=200
	// +kubebuilder:validation:items:Pattern=`^[a-zA-Z0-9._-]+$`
	// +listType=set
	// +optional
	Topics []string `json:"topics,omitempty"`

	// Skips are the messages every read of the destination's tables skips,
	// a resync's included, as an admin chose in the console: each one a
	// table stopped at, as it breaks its source's rules.
	// +kubebuilder:validation:MaxItems=1000
	// +listType=atomic
	// +optional
	Skips []MessagePlace `json:"skips,omitempty"`

	// Deletes is how a deleted row lands: Mark keeps it, marked deleted.
	// +kubebuilder:validation:Enum=Mark
	// +kubebuilder:default=Mark
	// +optional
	Deletes string `json:"deletes,omitempty"`

	// Mode is Batch, to catch the tables up every IntervalSeconds, or
	// Streaming, to catch each up as its changes arrive, which keeps the
	// warehouse running while its source is busy (docs/snowflake.md, Cost).
	// +kubebuilder:validation:Enum=Batch;Streaming
	// +kubebuilder:default=Batch
	// +optional
	Mode string `json:"mode,omitempty"`

	// IntervalSeconds is how often the tables catch up in batch, one of the
	// paces from a minute to a day, which decide the warehouse's credits
	// (docs/snowflake.md, Cost). A streaming destination keeps it for when
	// it is in batch again.
	// +kubebuilder:validation:Enum=60;300;900;3600;21600;86400
	// +kubebuilder:default=900
	// +optional
	IntervalSeconds int32 `json:"intervalSeconds,omitempty"`

	// State is Running, or Stopped to pause the destination: its tables and
	// offsets stay, and it catches up when it runs again, while the source's
	// topics still hold its changes.
	// +kubebuilder:validation:Enum=Running;Stopped
	// +kubebuilder:default=Running
	// +optional
	State string `json:"state,omitempty"`
}

// DestinationCheck is one check's outcome, as snowflake.Result.
type DestinationCheck struct {
	// Check names the check.
	Check string `json:"check"`

	// Status is pass, fail or skipped.
	// +kubebuilder:validation:Enum=pass;fail;skipped
	Status string `json:"status"`

	// Message says what was found and, when the check failed, what to do.
	Message string `json:"message"`
}

// DestinationChecks are the outcome of the destination's last checks.
type DestinationChecks struct {
	// Generation is the destination's generation the checks ran for.
	Generation int64 `json:"generation"`

	// RequestedAt is the value of CheckRequestAnnotation the checks answer.
	// +optional
	RequestedAt string `json:"requestedAt,omitempty"`

	// CheckedAt is when they ran.
	CheckedAt metav1.Time `json:"checkedAt"`

	// FailingSince is when they first failed, while they fail.
	// +optional
	FailingSince *metav1.Time `json:"failingSince,omitempty"`

	// Results are each check's outcome, in the order they ran.
	// +optional
	Results []DestinationCheck `json:"results,omitempty"`
}

// MessagePlace is where a message is in a topic.
type MessagePlace struct {
	Topic string `json:"topic"`
	// TopicID is the topic's ID, in hex, which a topic made again of the
	// same name does not have.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{32}$`
	TopicID string `json:"topicID"`
	// +kubebuilder:validation:Minimum=0
	Partition int32 `json:"partition"`
	// +kubebuilder:validation:Minimum=0
	Offset int64 `json:"offset"`
}

// DestinationTableStatus is how far one of a destination's tables is.
type DestinationTableStatus struct {
	// Schema is the source table's schema; empty for a custom source's
	// topic.
	Schema string `json:"schema"`

	// Name is the source table's name, or the custom source's topic.
	Name string `json:"name"`

	// WarehouseTable is the warehouse table it lands in, in the
	// destination's schema.
	// +optional
	WarehouseTable string `json:"warehouseTable,omitempty"`

	// State is Pending, Refused, Creating, Loading, Merging or Stopped.
	// +kubebuilder:validation:Enum=Pending;Refused;Creating;Loading;Merging;Stopped
	State string `json:"state"`

	// RowsMerged is how many rows the table's changes have merged.
	// +optional
	RowsMerged int64 `json:"rowsMerged,omitempty"`

	// LatestChangeAt is when the latest change merged committed in
	// Postgres, or, for a custom source's topic, was written to it.
	// +optional
	LatestChangeAt *metav1.Time `json:"latestChangeAt,omitempty"`

	// Message says why the table is refused, waits or stopped.
	// +optional
	Message string `json:"message,omitempty"`

	// StoppedAt is, of a custom source's topic, the message the table
	// stopped at, while it is stopped at one that cannot land, which an
	// admin may skip (spec.skips).
	// +optional
	StoppedAt *MessagePlace `json:"stoppedAt,omitempty"`

	// MissedChangesSince is when the destination controller found the table
	// missed changes, such as the deletes made while the source did not
	// sync it; the table stays refused until a resync asked for since is
	// done.
	// +optional
	MissedChangesSince *metav1.Time `json:"missedChangesSince,omitempty"`

	// Resync is how far the table's latest resync is.
	// +optional
	Resync *TableResync `json:"resync,omitempty"`

	// RowCheck compares the table's rows in Postgres and Snowflake; a
	// custom source's topic has none.
	// +optional
	RowCheck *TableRowCheck `json:"rowCheck,omitempty"`
}

// TableRowCheck is the last result of a table's row checks, and how the
// latest one went, as the sink reports it (docs/snowflake.md, Row counts).
// It holds counts and ranges of number, UUID and date keys, and no other
// values of the table.
type TableRowCheck struct {
	// Result is Match, Known or Differs; empty before the first.
	// +kubebuilder:validation:Enum=Match;Known;Differs
	// +optional
	Result string `json:"result,omitempty"`

	// Postgres is how many rows the result counted in Postgres.
	// +optional
	Postgres int64 `json:"postgres,omitempty"`

	// Snowflake is how many rows, not marked deleted, it counted in
	// Snowflake.
	// +optional
	Snowflake int64 `json:"snowflake,omitempty"`

	// CheckedAt is when the result was found.
	// +optional
	CheckedAt *metav1.Time `json:"checkedAt,omitempty"`

	// MatchedAt is when the counts last matched.
	// +optional
	MatchedAt *metav1.Time `json:"matchedAt,omitempty"`

	// FoundAt is when the difference shown was confirmed, and stays, once
	// the counts match again, as long as its saved copy.
	// +optional
	FoundAt *metav1.Time `json:"foundAt,omitempty"`

	// Ranges are the ranges of keys that differ, the largest differences
	// first; none for a key whose ranges only Postgres can tell.
	// +kubebuilder:validation:MaxItems=10
	// +optional
	Ranges []RowCheckRange `json:"ranges,omitempty"`

	// SavedTable is the copy of the warehouse table that the sink saved,
	// in the destination's schema, when the counts first differed.
	// +optional
	SavedTable string `json:"savedTable,omitempty"`

	// Known is how many rows more Snowflake has than Postgres, or less if
	// negative, since the table's partitions changed.
	// +optional
	Known int64 `json:"known,omitempty"`

	// KnownSince is when that was noticed.
	// +optional
	KnownSince *metav1.Time `json:"knownSince,omitempty"`

	// Partitions is a digest of the table's partitions as last counted.
	// +optional
	Partitions string `json:"partitions,omitempty"`

	// Running is Counting, Landing or Confirming while a check runs.
	// +kubebuilder:validation:Enum=Counting;Landing;Confirming
	// +optional
	Running string `json:"running,omitempty"`

	// Percent is about how much of the table the running check counted in
	// Postgres, by Postgres's own estimate of the table's rows.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=99
	// +optional
	Percent int32 `json:"percent,omitempty"`

	// NotChecked says why the last check gave no result, if it gave none.
	// +optional
	NotChecked string `json:"notChecked,omitempty"`

	// AttemptedAt is when the last check began.
	// +optional
	AttemptedAt *metav1.Time `json:"attemptedAt,omitempty"`

	// RequestedAt is the request the last check answered: the table's value
	// in RowCheckRequestAnnotation.
	// +optional
	RequestedAt string `json:"requestedAt,omitempty"`
}

// Difference is how many rows more Snowflake has than Postgres, or less if
// negative, besides those known since the table's partitions changed.
func (c *TableRowCheck) Difference() int64 { return c.Snowflake - c.Postgres - c.Known }

// RowCheckRange is a range of a table's keys whose rows differ.
type RowCheckRange struct {
	// After is the key the range begins after; empty for the first.
	// +optional
	After string `json:"after,omitempty"`

	// To is the range's last key; empty for the last range.
	// +optional
	To string `json:"to,omitempty"`

	// Postgres and Snowflake are its rows in each.
	Postgres  int64 `json:"postgres"`
	Snowflake int64 `json:"snowflake"`
}

// TableResync is how far a table's latest resync is, as the sink reports it
// from the table's offsets table in Snowflake, which holds its truth.
type TableResync struct {
	// RequestedAt is the request it answers: the table's value in
	// ResyncRequestAnnotation, or ResyncStart.
	RequestedAt string `json:"requestedAt"`

	// Attempt names the attempt to the source controller, which copies the
	// table again for the key <destination>/<attempt>.
	// +optional
	Attempt string `json:"attempt,omitempty"`

	// State is Copying, Done or Failed.
	// +kubebuilder:validation:Enum=Copying;Done;Failed
	State string `json:"state"`

	// Message says what the resync waits for, or why it failed.
	// +optional
	Message string `json:"message,omitempty"`

	// StoppedAt is, of a custom source's topic, the message the resync's
	// copy waits at, which an admin may skip as a table's, while it waits
	// there.
	// +optional
	StoppedAt *MessagePlace `json:"stoppedAt,omitempty"`

	// FinishedAt is when the copy replaced the warehouse table's rows.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}

// SnowflakeDestinationStatus is how far the destination is.
type SnowflakeDestinationStatus struct {
	// ObservedGeneration is the generation of the destination the status
	// describes.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Phase is Pending, Loading, Merging, Stopped or Failed.
	// +kubebuilder:validation:Enum=Pending;Loading;Merging;Stopped;Failed
	// +optional
	Phase string `json:"phase,omitempty"`

	// PublicKey is the public half of the destination's key, as the setup
	// SQL gives it to the user: the base64 of its DER.
	// +optional
	PublicKey string `json:"publicKey,omitempty"`

	// Checks are the outcome of the destination's last checks.
	// +optional
	Checks *DestinationChecks `json:"checks,omitempty"`

	// Tables is how far each table is.
	// +listType=map
	// +listMapKey=schema
	// +listMapKey=name
	// +optional
	Tables []DestinationTableStatus `json:"tables,omitempty"`

	// Conditions are Checked and Ready.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// SnowflakeDestination delivers tables of one of a customer's Postgres
// sources, or topics of one of their custom sources, into their Snowflake
// account, each merged by key into a table of its own (docs/snowflake.md).
// It lives in the customer's namespace, and its name follows the rules of
// snowflake.ValidateName.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sfdest
// +kubebuilder:printcolumn:name="Source",type=string,JSONPath=`.spec.source`
// +kubebuilder:printcolumn:name="Custom Source",type=string,JSONPath=`.spec.customSource`
// +kubebuilder:printcolumn:name="Account",type=string,JSONPath=`.spec.account`
// +kubebuilder:printcolumn:name="Schema",type=string,JSONPath=`.spec.schema`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.spec.state`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 40 && self.metadata.name.matches('^[a-z]([-a-z0-9]*[a-z0-9])?$')",message="the name is in the destination's Snowflake names: at most 40 lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit"
type SnowflakeDestination struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SnowflakeDestinationSpec   `json:"spec"`
	Status SnowflakeDestinationStatus `json:"status,omitempty"`
}

// SnowflakeDestinationList is a list of SnowflakeDestinations.
//
// +kubebuilder:object:root=true
type SnowflakeDestinationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SnowflakeDestination `json:"items"`
}

// SourceName is the name of the destination's source, of either kind: no
// two sources share a name.
func (d *SnowflakeDestination) SourceName() string {
	if d.Spec.CustomSource != "" {
		return d.Spec.CustomSource
	}
	return d.Spec.Source
}

// Custom reports whether the destination delivers a custom source's topics.
func (d *SnowflakeDestination) Custom() bool { return d.Spec.CustomSource != "" }

// SourceTables are the tables the destination delivers: its Postgres
// source's tables, or its custom source's topics, each as the table of no
// schema named after it.
func (d *SnowflakeDestination) SourceTables() []PostgresTable {
	if !d.Custom() {
		return d.Spec.Tables
	}
	tables := make([]PostgresTable, len(d.Spec.Topics))
	for i, topic := range d.Spec.Topics {
		tables[i] = PostgresTable{Name: topic}
	}
	return tables
}

// Lands reports whether the sink runs the destination's engine: it runs, is not
// being deleted, has passed its checks, and is neither refused nor waiting
// for its source.
func (d *SnowflakeDestination) Lands() bool {
	if d.Spec.State == StateStopped || !d.DeletionTimestamp.IsZero() || d.Status.PublicKey == "" {
		return false
	}
	checked := meta.FindStatusCondition(d.Status.Conditions, ConditionChecked)
	ready := meta.FindStatusCondition(d.Status.Conditions, ConditionReady)
	if checked == nil || checked.Status != metav1.ConditionTrue || ready == nil {
		return false
	}
	return ready.Reason != DestinationReasonRefused && ready.Reason != DestinationReasonWaitingForSource &&
		ready.Reason != DestinationReasonNotChecked && ready.Reason != DestinationReasonStopped
}

// Streaming reports whether the destination's tables catch up as their
// changes arrive.
func (d *SnowflakeDestination) Streaming() bool { return d.Spec.Mode == ModeStreaming }
