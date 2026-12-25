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

	// CreateHistoryObjects creates the table of the current entries of the history, with a range partition for each week.
	// +required
	CreateHistoryObjects string `json:"createHistoryObjects"`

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

	// LockRevision takes the row lock of the counter, and reads the current revision.
	// +required
	LockRevision string `json:"lockRevision"`

	// ReadGroupEntries reads the mod revision and the create revision of the entries of the keys $1.
	// +required
	ReadGroupEntries string `json:"readGroupEntries"`

	// WriteGroup writes the entries and the events of a group, sets the counter, and notifies once.
	// +required
	WriteGroup string `json:"writeGroup"`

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

	// SetLockTimeout sets the lock timeout $1 of the transaction.
	// +required
	SetLockTimeout string `json:"setLockTimeout"`

	// ReadPartitions reads the names of the partitions of the table $1.
	// +required
	ReadPartitions string `json:"readPartitions"`

	// CreatePartition creates the partition {partition} of the table of the entries, for the keys from {start} to {end}.
	// +required
	CreatePartition string `json:"createPartition"`

	// DropPartition drops the partition {partition}.
	// +required
	DropPartition string `json:"dropPartition"`
}
