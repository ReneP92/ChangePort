package v1alpha1

import (
	"encoding/json"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SchemaChangeAcknowledgement is an admin's acknowledgement of a table's kept
// schema change, as SchemaAcknowledgementsAnnotation holds it.
type SchemaChangeAcknowledgement struct {
	// Schema and Name name the table.
	Schema string `json:"schema"`
	Name   string `json:"name"`
	// Part and Version name the change.
	Part    string `json:"part"`
	Version int    `json:"version"`
	// By is the admin's Clerk user ID, and At when they acknowledged it.
	By string      `json:"by"`
	At metav1.Time `json:"at"`
}

// SchemaAcknowledgements returns the acknowledgements the source's
// SchemaAcknowledgementsAnnotation holds.
func (s *PostgresSource) SchemaAcknowledgements() ([]SchemaChangeAcknowledgement, error) {
	value, ok := s.Annotations[SchemaAcknowledgementsAnnotation]
	if !ok {
		return nil, nil
	}
	var acknowledgements []SchemaChangeAcknowledgement
	if err := json.Unmarshal([]byte(value), &acknowledgements); err != nil {
		return nil, fmt.Errorf("read the annotation %s: %w", SchemaAcknowledgementsAnnotation, err)
	}
	return acknowledgements, nil
}

// Acknowledge marks the table's kept change that a names as acknowledged,
// unless someone did already, and reports whether it did.
func (t *TableStatus) Acknowledge(a SchemaChangeAcknowledgement) bool {
	if t.Schema != a.Schema || t.Name != a.Name {
		return false
	}
	for i := range t.SchemaChanges {
		change := &t.SchemaChanges[i]
		if change.Part == a.Part && change.Version == a.Version && change.AcknowledgedBy == "" {
			at := a.At
			change.AcknowledgedBy, change.AcknowledgedAt = a.By, &at
			return true
		}
	}
	return false
}
