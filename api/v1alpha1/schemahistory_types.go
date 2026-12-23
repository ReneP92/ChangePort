package v1alpha1

import (
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The kinds of source, as metrics and alerts label what is theirs.
const (
	SourceKindPostgres = "postgres"
	SourceKindCustom   = "custom"
)

// SchemaAcknowledgementsAnnotation holds the acknowledgements of schema
// changes that the customer's admins made in the console, a JSON array of
// SchemaChangeAcknowledgement, on the PostgresSource or TopicSchemas whose
// status keeps the changes. The resource's controller moves them into the
// changes and then removes the annotation: the status has no other writer.
const SchemaAcknowledgementsAnnotation = "changeport.io/schema-changes-acknowledged"

// SchemaHistory is what became of a topic's schemas: how far their versions
// are classified, and the changes that can hurt the topic's consumers.
type SchemaHistory struct {
	// SchemaVersions are the versions of the topic's schemas last
	// classified (docs/cdc.md, Schema changes).
	// +optional
	SchemaVersions *SchemaVersions `json:"schemaVersions,omitempty"`

	// SchemaChanges are the topic's latest schema changes that can hurt its
	// consumers, oldest first.
	// +kubebuilder:validation:MaxItems=10
	// +optional
	SchemaChanges []SchemaChange `json:"schemaChanges,omitempty"`
}

// SchemaVersions are versions of a topic's value and key subjects in the
// customer's schema registry, <topic>-value and <topic>-key; 0 is a subject
// the registry has no version of yet.
type SchemaVersions struct {
	Value int `json:"value"`
	Key   int `json:"key"`
}

// The parts of a topic's schema.
const (
	SchemaPartValue = "Value"
	SchemaPartKey   = "Key"
)

// SchemaChange is a version of a topic's schema that can hurt its
// consumers.
type SchemaChange struct {
	// At is when the controller found it.
	At metav1.Time `json:"at"`

	// Part is Value, for a table's columns or a value's fields, or Key.
	// +kubebuilder:validation:Enum=Value;Key
	Part string `json:"part"`

	// Version is the version of the topic's value or key subject.
	Version int `json:"version"`

	// Severity is the worst of its columns' changes.
	// +kubebuilder:validation:Enum=Caution;Breaking;Dangerous
	Severity string `json:"severity"`

	// Message says what changed and what that does to consumers, without
	// naming the table or topic, which the timeline's event of it does.
	Message string `json:"message"`

	// Columns are its changes, column by column, or for a custom source's
	// topic field by field, the first 20.
	// +kubebuilder:validation:MaxItems=20
	Columns []ColumnChange `json:"columns"`

	// AcknowledgedBy is the Clerk user ID of the customer's admin who
	// acknowledged it in the console, which then no longer alerts
	// (SchemaAcknowledgementsAnnotation).
	// +kubebuilder:validation:MaxLength=63
	// +optional
	AcknowledgedBy string `json:"acknowledgedBy,omitempty"`

	// AcknowledgedAt is when they did.
	// +optional
	AcknowledgedAt *metav1.Time `json:"acknowledgedAt,omitempty"`
}

// ColumnChange is one column's, or field's, change in a SchemaChange.
type ColumnChange struct {
	// Column is its name. A field of a record inside the value is named
	// after its record, as Address.zip, and ValuesChanged names the enum.
	Column string `json:"column"`

	// NewColumn is its new name, for ColumnRenamed, probable unless the
	// schema names the old one as its alias.
	// +optional
	NewColumn string `json:"newColumn,omitempty"`

	// Kind is what happened to it.
	// +kubebuilder:validation:Enum=ColumnAdded;ColumnDropped;ColumnRenamed;TypeChanged;NullAllowed;NullForbidden;PrecisionChanged;ScaleChanged;DefaultChanged;ValuesChanged
	Kind string `json:"kind"`

	// From and To are its type before and after, as Avro and Debezium name
	// it, such as "decimal(12,2) or null".
	// +optional
	From string `json:"from,omitempty"`
	// +optional
	To string `json:"to,omitempty"`

	// Severity is how much it can hurt consumers.
	// +kubebuilder:validation:Enum=Safe;Caution;Breaking;Dangerous
	Severity string `json:"severity"`
}

// SchemaChangeAcknowledgement is an admin's acknowledgement of a kept schema
// change, as SchemaAcknowledgementsAnnotation holds it.
type SchemaChangeAcknowledgement struct {
	// Schema and Name name the table of a PostgresSource; a TopicSchemas is
	// of one topic, and needs neither.
	Schema string `json:"schema,omitempty"`
	Name   string `json:"name,omitempty"`
	// Part and Version name the change.
	Part    string `json:"part"`
	Version int    `json:"version"`
	// By is the admin's Clerk user ID, and At when they acknowledged it.
	By string      `json:"by"`
	At metav1.Time `json:"at"`
}

// SchemaAcknowledgements returns the acknowledgements that an object's
// SchemaAcknowledgementsAnnotation holds.
func SchemaAcknowledgements(object metav1.Object) ([]SchemaChangeAcknowledgement, error) {
	value, ok := object.GetAnnotations()[SchemaAcknowledgementsAnnotation]
	if !ok {
		return nil, nil
	}
	var acknowledgements []SchemaChangeAcknowledgement
	if err := json.Unmarshal([]byte(value), &acknowledgements); err != nil {
		return nil, fmt.Errorf("read the annotation %s: %w", SchemaAcknowledgementsAnnotation, err)
	}
	return acknowledgements, nil
}

// Acknowledge marks the kept change that a names as acknowledged, unless
// someone did already, and reports whether it did.
func (h *SchemaHistory) Acknowledge(a SchemaChangeAcknowledgement) bool {
	for i := range h.SchemaChanges {
		change := &h.SchemaChanges[i]
		if change.Part == a.Part && change.Version == a.Version && change.AcknowledgedBy == "" {
			at := a.At
			change.AcknowledgedBy, change.AcknowledgedAt = a.By, &at
			return true
		}
	}
	return false
}

// Acknowledge marks the table's kept change that a names as acknowledged,
// unless someone did already, and reports whether it did.
func (t *TableStatus) Acknowledge(a SchemaChangeAcknowledgement) bool {
	return t.Schema == a.Schema && t.Name == a.Name && t.SchemaHistory.Acknowledge(a)
}
