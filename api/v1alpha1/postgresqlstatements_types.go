package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true

// PostgreSQLStatements is the file of the SQL of the PostgreSQL mode of the apiserver, and no custom resource.
type PostgreSQLStatements struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec holds the statements.
	// +required
	Spec PostgreSQLStatementsSpec `json:"spec"`
}

// PostgreSQLStatementsSpec holds the statements by name, with the quoted names of a resource in braces.
type PostgreSQLStatementsSpec struct {
	// SetupLock takes the advisory lock $1 of the setup until the end of its transaction.
	// +required
	SetupLock string `json:"setupLock"`

	// TablesExist reports whether the tables $1, $2 and $3 and the index $4 exist.
	// +required
	TablesExist string `json:"tablesExist"`

	// SchemaExists reports whether the schema $1 exists.
	// +required
	SchemaExists string `json:"schemaExists"`

	// CreateSchema creates the schema.
	// +required
	CreateSchema string `json:"createSchema"`

	// CreateMeta creates the table of the revision counter.
	// +required
	CreateMeta string `json:"createMeta"`

	// CreateCounter creates the row of the counter.
	// +required
	CreateCounter string `json:"createCounter"`

	// CreateObjects creates the table of the current entries.
	// +required
	CreateObjects string `json:"createObjects"`

	// CreateEvents creates the table of the events.
	// +required
	CreateEvents string `json:"createEvents"`

	// CreateEventsKey creates the index of the events by key.
	// +required
	CreateEventsKey string `json:"createEventsKey"`

	// ReadRevision reads the current revision.
	// +required
	ReadRevision string `json:"readRevision"`

	// EstimateObjects estimates the number of the entries of the table $1.
	// +required
	EstimateObjects string `json:"estimateObjects"`

	// ReadEntry reads the current revision and the entry of the key $1.
	// +required
	ReadEntry string `json:"readEntry"`

	// IncrementRevision gives a write the next revision.
	// +required
	IncrementRevision string `json:"incrementRevision"`

	// CreateEntry creates an entry and its event, and notifies.
	// +required
	CreateEntry string `json:"createEntry"`

	// UpdateEntry updates an entry, adds its event, and notifies.
	// +required
	UpdateEntry string `json:"updateEntry"`

	// DeleteEntry deletes an entry, adds its event, and notifies.
	// +required
	DeleteEntry string `json:"deleteEntry"`

	// ReadRevisions reads the current revision and the revision of the oldest kept event.
	// +required
	ReadRevisions string `json:"readRevisions"`

	// ReadRange reads the entries of a range of keys at a revision.
	// +required
	ReadRange string `json:"readRange"`

	// CountRange counts the entries of a range of keys at a revision.
	// +required
	CountRange string `json:"countRange"`

	// ReadEvents reads the current revision and the next events after a revision.
	// +required
	ReadEvents string `json:"readEvents"`

	// RetentionLock tries to take the advisory lock of the retention of the events until the end of its transaction.
	// +required
	RetentionLock string `json:"retentionLock"`

	// ReadRetentionBoundary reads the oldest revision that the retention keeps.
	// +required
	ReadRetentionBoundary string `json:"readRetentionBoundary"`

	// DeleteExpiredEvents deletes one batch of the events before the boundary of the retention.
	// +required
	DeleteExpiredEvents string `json:"deleteExpiredEvents"`

	// ReadTableSizes reads the size of the tables $1 and $2 in bytes.
	// +required
	ReadTableSizes string `json:"readTableSizes"`
}
