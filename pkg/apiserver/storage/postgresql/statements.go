package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// codecs decode a PostgreSQLStatements, and refuse a field that the API does not have: an unknown name.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(incidentv1alpha1.AddConfigurationToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// statementField is one statement of a PostgreSQLStatementsSpec: its name in the file, and its SQL in the spec.
type statementField struct {
	// name is the name of the statement in the file.
	name string

	// sql points to the SQL of the statement in its spec.
	sql *string

	// ddl tells that the statement changes the schema: PostgreSQL cannot PREPARE it.
	ddl bool
}

// LoadStatements reads the PostgreSQLStatements of the YAML file at path, with a statement for each name.
func LoadStatements(path string) (*incidentv1alpha1.PostgreSQLStatementsSpec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the statements of PostgreSQL: %w", err)
	}

	obj, _, err := codecs.UniversalDeserializer().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the statements of PostgreSQL in %s: %w", path, err)
	}

	file, ok := obj.(*incidentv1alpha1.PostgreSQLStatements)
	if !ok {
		return nil, fmt.Errorf("the statements file %s is a %T, not a PostgreSQLStatements", path, obj)
	}

	var errs []error

	for _, field := range statementFields(&file.Spec) {
		if strings.TrimSpace(*field.sql) == "" {
			errs = append(errs, fmt.Errorf("the statement %s is missing", field.name))
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to check the statements of PostgreSQL in %s: %w", path, err)
	}

	return &file.Spec, nil
}

// withNames returns a copy of statements with the quoted names of names in the place of the names in braces.
func withNames(
	statements *incidentv1alpha1.PostgreSQLStatementsSpec,
	names *strings.Replacer,
) *incidentv1alpha1.PostgreSQLStatementsSpec {
	named := *statements

	for _, field := range statementFields(&named) {
		*field.sql = names.Replace(*field.sql)
	}

	return &named
}

// prepareStatements asks PostgreSQL to PREPARE each statement that is no DDL, in tx: a refused statement is an error.
func prepareStatements(
	ctx context.Context,
	tx *sql.Tx,
	statements *incidentv1alpha1.PostgreSQLStatementsSpec,
) error {
	for _, field := range statementFields(statements) {
		if field.ddl {
			continue
		}

		prepared, err := tx.PrepareContext(ctx, *field.sql)
		if err != nil {
			return fmt.Errorf("failed to prepare the statement %s: %w", field.name, err)
		}

		if err := prepared.Close(); err != nil {
			return fmt.Errorf("failed to close the prepared statement %s: %w", field.name, err)
		}
	}

	return nil
}

// statementFields returns the statements of spec by name, with pointers into spec.
func statementFields(spec *incidentv1alpha1.PostgreSQLStatementsSpec) []statementField {
	return []statementField{
		{name: "setupLock", sql: &spec.SetupLock},
		{name: "tablesExist", sql: &spec.TablesExist},
		{name: "schemaExists", sql: &spec.SchemaExists},
		{name: "createSchema", sql: &spec.CreateSchema, ddl: true},
		{name: "createMeta", sql: &spec.CreateMeta, ddl: true},
		{name: "createCounter", sql: &spec.CreateCounter},
		{name: "createObjects", sql: &spec.CreateObjects, ddl: true},
		{name: "createHistoryObjects", sql: &spec.CreateHistoryObjects, ddl: true},
		{name: "createEvents", sql: &spec.CreateEvents, ddl: true},
		{name: "createEventsKey", sql: &spec.CreateEventsKey, ddl: true},
		{name: "readRevision", sql: &spec.ReadRevision},
		{name: "estimateObjects", sql: &spec.EstimateObjects},
		{name: "readEntry", sql: &spec.ReadEntry},
		{name: "lockRevision", sql: &spec.LockRevision},
		{name: "readGroupEntries", sql: &spec.ReadGroupEntries},
		{name: "writeGroup", sql: &spec.WriteGroup},
		{name: "readRevisions", sql: &spec.ReadRevisions},
		{name: "readRange", sql: &spec.ReadRange},
		{name: "countRange", sql: &spec.CountRange},
		{name: "readEvents", sql: &spec.ReadEvents},
		{name: "retentionLock", sql: &spec.RetentionLock},
		{name: "readRetentionBoundary", sql: &spec.ReadRetentionBoundary},
		{name: "deleteExpiredEvents", sql: &spec.DeleteExpiredEvents},
		{name: "readTableSizes", sql: &spec.ReadTableSizes},
		{name: "setLockTimeout", sql: &spec.SetLockTimeout},
		{name: "readPartitions", sql: &spec.ReadPartitions},
		{name: "createPartition", sql: &spec.CreatePartition, ddl: true},
		{name: "dropPartition", sql: &spec.DropPartition, ddl: true},
	}
}
