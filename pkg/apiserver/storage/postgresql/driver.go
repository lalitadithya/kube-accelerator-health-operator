package postgresql

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"
	"go.opentelemetry.io/otel/attribute"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// storageName names PostgreSQL in the list metrics of the stores.
const storageName = "postgresql"

// The attributes of the spans of the driver.
const (
	// resourceAttribute is the resource of a call of the driver.
	resourceAttribute = attribute.Key("storage.resource")

	// keyAttribute is the key of a get or a write.
	keyAttribute = attribute.Key("storage.key")

	// revisionAttribute is the revision of a read, or the revision after which a watch reads the events.
	revisionAttribute = attribute.Key("storage.revision")
)

// maxNameLength is the longest name of a schema, a table, an index or a channel of PostgreSQL, in bytes.
const maxNameLength = 63

// setupLock is the key of the advisory lock that makes the setups of the tables run one at a time in a database.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: setupLockKey
const setupLock int64 = 2026122401

// The retention of the events.
const (
	// eventRetention is the age after which the driver deletes an event: a read or a watch before it is too old.
	eventRetention = 5 * time.Minute

	// retentionPeriod is the time between two deletes of the expired events.
	retentionPeriod = time.Minute
)

// The suffixes of the names of the tables of a resource.
const (
	// metaSuffix ends the name of the table of the revision counter.
	metaSuffix = "_meta"

	// objectsSuffix ends the name of the table of the current entries.
	objectsSuffix = "_objects"

	// eventsSuffix ends the name of the table of the events.
	eventsSuffix = "_events"

	// eventsKeySuffix ends the name of the index of the events by key.
	eventsKeySuffix = "_events_key"
)

// The SQL of the setup. Open replaces the names in braces with the quoted names of the resource.
const (
	// tablesExist reports whether the tables and the index exist. A setup that finds them takes no lock of a table.
	tablesExist = `SELECT to_regclass($1) IS NOT NULL AND to_regclass($2) IS NOT NULL AND to_regclass($3) IS NOT NULL
		AND to_regclass($4) IS NOT NULL`

	// schemaExists reports whether the schema exists, so that a user with no CREATE on the database can use it.
	schemaExists = `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`

	// createSchema creates the schema.
	createSchema = `CREATE SCHEMA {schema}`

	// createMeta creates the table of the revision counter, with one row.
	createMeta = `CREATE TABLE IF NOT EXISTS {meta} (
		singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
		revision bigint NOT NULL
	)`

	// createCounter creates the row of the counter, at the revision 1 of an empty resource.
	createCounter = `INSERT INTO {meta} (revision) SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM {meta})`

	// createObjects creates the table of the current entries.
	createObjects = `CREATE TABLE IF NOT EXISTS {objects} (
		key bytea PRIMARY KEY,
		value bytea NOT NULL,
		mod_revision bigint NOT NULL,
		create_revision bigint NOT NULL
	)`

	// createEvents creates the table of the events: the value before and after each write, and its time.
	createEvents = `CREATE TABLE IF NOT EXISTS {events} (
		revision bigint PRIMARY KEY,
		key bytea NOT NULL,
		value bytea,
		create_revision bigint NOT NULL,
		prev_revision bigint NOT NULL,
		prev_value bytea,
		at timestamptz NOT NULL DEFAULT now()
	)`

	// createEventsKey creates the index of the events by key, for the reads of an older revision.
	createEventsKey = `CREATE INDEX IF NOT EXISTS {eventsKey} ON {events} (key, revision)`
)

// The SQL of the reads and the writes. Open replaces the names in braces with the quoted names of the resource.
const (
	// readRevision reads the current revision.
	readRevision = `SELECT revision FROM {meta}`

	// readEntry reads the current revision and the entry of the key $1, in one snapshot.
	readEntry = `SELECT meta.revision, objects.value, objects.mod_revision, objects.create_revision
		FROM {meta} AS meta
		LEFT JOIN {objects} AS objects ON objects.key = $1`

	// incrementRevision gives a write the next revision. Its row lock orders the writes of the resource until the commit.
	incrementRevision = `UPDATE {meta} SET revision = revision + 1 RETURNING revision`

	// createEntry adds the entry of the key $1 at the revision $3 with the value $2, its event and a notification on $4.
	createEntry = `WITH created AS (
			INSERT INTO {objects} (key, value, mod_revision, create_revision)
			VALUES ($1, $2, $3, $3)
			ON CONFLICT (key) DO NOTHING
			RETURNING key
		), event AS (
			INSERT INTO {events} (revision, key, value, create_revision, prev_revision)
			SELECT $3, key, $2, $3, 0 FROM created
			RETURNING revision
		)
		SELECT pg_notify($4, revision::text) FROM event`

	// updateEntry replaces the entry of $1 at the mod revision $4 with $2 at $3, adds its event, and notifies $5.
	updateEntry = `WITH previous AS (
			SELECT key, value, create_revision FROM {objects} WHERE key = $1 AND mod_revision = $4
		), updated AS (
			UPDATE {objects} AS objects SET value = $2, mod_revision = $3
			FROM previous
			WHERE objects.key = previous.key
			RETURNING previous.value AS prev_value, previous.create_revision
		), event AS (
			INSERT INTO {events} (revision, key, value, create_revision, prev_revision, prev_value)
			SELECT $3, $1, $2, create_revision, $4, prev_value FROM updated
			RETURNING revision
		)
		SELECT pg_notify($5, revision::text) FROM event`

	// deleteEntry deletes the entry of $1 at the mod revision $3 at the revision $2, adds its event, and notifies $4.
	deleteEntry = `WITH deleted AS (
			DELETE FROM {objects} WHERE key = $1 AND mod_revision = $3
			RETURNING key, value, create_revision
		), event AS (
			INSERT INTO {events} (revision, key, create_revision, prev_revision, prev_value)
			SELECT $2, key, create_revision, $3, value FROM deleted
			RETURNING revision
		)
		SELECT pg_notify($4, revision::text) FROM event`

	// deleteEvents deletes the events before the oldest event younger than $1 seconds, or all: the rest has no gap.
	deleteEvents = `DELETE FROM {events}
		WHERE revision < coalesce(
			(SELECT min(revision) FROM {events} WHERE at >= now() - make_interval(secs => $1)),
			(SELECT revision + 1 FROM {meta})
		)`
)

// Driver is an mvcc.Driver on PostgreSQL for one resource.
type Driver struct {
	// client is the client of PostgreSQL, which the caller owns. Its timeout limits each operation.
	client *Client

	// resource is the resource of the driver, in the logs.
	resource string

	// objects is the quoted name of the table of the current entries, with its schema.
	objects string

	// channel is the channel of the notifications of the writes of the resource.
	channel string

	// keepalive is the wait of a watch with no notification before its ping: keepaliveInterval, or less in a spec.
	keepalive time.Duration

	// statements are the SQL of the reads and the writes, with the quoted names of the resource.
	statements statements

	// stopRetention stops the goroutine that deletes the expired events.
	stopRetention context.CancelFunc

	// retention waits for the goroutine that deletes the expired events.
	retention sync.WaitGroup
}

var _ mvcc.Driver = &Driver{}

// NewDecorator returns a generic.StorageDecorator that keeps each resource in its tables in the schema.
func NewDecorator(client *Client, schema string) generic.StorageDecorator {
	return func(
		config *storagebackend.ConfigForResource,
		resourcePrefix string,
		keyFunc func(runtime.Object) (string, error),
		newFunc func() runtime.Object,
		newListFunc func() runtime.Object,
		getAttrsFunc storage.AttrFunc,
		triggerFuncs storage.IndexerFuncs,
		indexers *toolscache.Indexers,
	) (storage.Interface, factory.DestroyFunc, error) {
		open := func() (mvcc.Driver, error) {
			return Open(context.Background(), client, schema, config.GroupResource.Resource)
		}

		decorator := mvcc.NewDecorator(storageName, open)

		return decorator(
			config,
			resourcePrefix,
			keyFunc,
			newFunc,
			newListFunc,
			getAttrsFunc,
			triggerFuncs,
			indexers,
		)
	}
}

// Open returns the driver of resource in the schema, and creates the schema and the tables when they do not exist.
func Open(ctx context.Context, client *Client, schema, resource string) (*Driver, error) {
	RegisterMetrics()

	channel := schema + "." + resource

	for _, name := range []string{schema, resource + eventsKeySuffix, channel} {
		if len(name) > maxNameLength {
			return nil, fmt.Errorf("the name %q is longer than %d bytes", name, maxNameLength)
		}
	}

	quotedSchema := pq.QuoteIdentifier(schema)
	names := strings.NewReplacer(
		"{schema}",
		quotedSchema,
		"{meta}",
		quotedSchema+"."+pq.QuoteIdentifier(resource+metaSuffix),
		"{objects}",
		quotedSchema+"."+pq.QuoteIdentifier(resource+objectsSuffix),
		"{events}",
		quotedSchema+"."+pq.QuoteIdentifier(resource+eventsSuffix),
		"{eventsKey}",
		pq.QuoteIdentifier(resource+eventsKeySuffix),
	)

	driver := &Driver{
		client:     client,
		resource:   resource,
		objects:    names.Replace("{objects}"),
		channel:    channel,
		keepalive:  keepaliveInterval,
		statements: newStatements(names),
	}

	if err := driver.setup(ctx, names, schema); err != nil {
		return nil, fmt.Errorf("failed to prepare the tables of %s in the PostgreSQL schema %s: %w", resource, schema, err)
	}

	registerSeries(resource)

	retentionCtx, stopRetention := context.WithCancel(context.Background())
	driver.stopRetention = stopRetention
	driver.retention.Go(func() { driver.keepEvents(retentionCtx) })

	return driver, nil
}

// setup creates the schema, the tables and the counter that do not exist, under the advisory lock setupLock.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: withSetupLock
func (d *Driver) setup(ctx context.Context, names *strings.Replacer, schema string) error {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	tx, err := d.client.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin the transaction of the setup: %w", err)
	}

	if err := createTables(ctx, tx, names, schema); err != nil {
		rollback(tx)

		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit the setup: %w", err)
	}

	return nil
}

// createTables creates the schema and the tables of the names in tx when one does not exist, under setupLock.
func createTables(ctx context.Context, tx *sql.Tx, names *strings.Replacer, schema string) error {
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", setupLock); err != nil {
		return fmt.Errorf("failed to take the lock of the setup: %w", err)
	}

	var complete bool

	err := tx.
		QueryRowContext(
			ctx,
			tablesExist,
			names.Replace("{meta}"),
			names.Replace("{objects}"),
			names.Replace("{events}"),
			names.Replace("{schema}.{eventsKey}"),
		).
		Scan(&complete)
	if err != nil {
		return fmt.Errorf("failed to find the tables: %w", err)
	}

	if complete {
		return nil
	}

	var exists bool

	if err := tx.QueryRowContext(ctx, schemaExists, schema).Scan(&exists); err != nil {
		return fmt.Errorf("failed to find the schema: %w", err)
	}

	statements := []string{createMeta, createCounter, createObjects, createEvents, createEventsKey}
	if !exists {
		statements = append([]string{createSchema}, statements...)
	}

	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, names.Replace(statement)); err != nil {
			return fmt.Errorf("failed to create a part of the schema: %w", err)
		}
	}

	return nil
}

// rollback rolls back tx after a failed statement, and only logs a failure: a lost connection ends the transaction.
func rollback(tx *sql.Tx) {
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		klog.V(4).InfoS("Failed to roll back a transaction", "err", err)
	}
}

// Close implements mvcc.Driver: it stops the delete of the expired events. The client stays open.
func (d *Driver) Close() error {
	d.stopRetention()
	d.retention.Wait()

	return nil
}

// Locate implements mvcc.Driver: it names the key in the hex format of bytea and the table of the entries.
func (d *Driver) Locate(key string) string {
	return fmt.Sprintf(`the key '\x%s' in the PostgreSQL table %s`, hex.EncodeToString([]byte(key)), d.objects)
}

// Get implements mvcc.Driver with one statement, which reads the counter and the entry in one snapshot.
func (d *Driver) Get(ctx context.Context, key string) (entry *mvcc.Entry, revision int64, err error) {
	ctx, span := tracing.Start(ctx, "postgresql.get", resourceAttribute.String(d.resource), keyAttribute.String(key))
	defer tracing.End(span, &err)

	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	var (
		value          []byte
		modRevision    sql.NullInt64
		createRevision sql.NullInt64
	)

	err = d.client.db.
		QueryRowContext(ctx, d.statements.readEntry, []byte(key)).
		Scan(&revision, &value, &modRevision, &createRevision)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read the entry: %w", err)
	}

	if !modRevision.Valid {
		return nil, revision, nil
	}

	entry = &mvcc.Entry{
		Key:            key,
		Value:          nonNil(value),
		ModRevision:    modRevision.Int64,
		CreateRevision: createRevision.Int64,
	}

	return entry, revision, nil
}

// Revision implements mvcc.Driver. A read of the primary is never older than a write that a client saw.
func (d *Driver) Revision(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	var revision int64

	if err := d.client.db.QueryRowContext(ctx, d.statements.readRevision).Scan(&revision); err != nil {
		return 0, fmt.Errorf("failed to read the revision: %w", err)
	}

	mvcc.RecordRevision(d.resource, revision)

	return revision, nil
}

// Write implements mvcc.Driver in one transaction. Its statements read the entry that they replace: no previous.
func (d *Driver) Write(
	ctx context.Context,
	key string,
	value []byte,
	expected int64,
	_ mvcc.Previous,
) (revision int64, err error) {
	if expected == 0 && value == nil {
		return 0, errors.New("a create needs a value")
	}

	if len(value) > mvcc.MaxValueSize {
		return 0, mvcc.ErrTooLarge
	}

	ctx, span := tracing.Start(
		ctx,
		writeOperation(expected, value),
		resourceAttribute.String(d.resource),
		keyAttribute.String(key),
	)
	defer tracing.End(span, &err)

	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	tx, err := d.client.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin the transaction of the write: %w", err)
	}

	revision, err = d.write(ctx, tx, key, value, expected)
	if err != nil {
		rollback(tx)

		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit the write of %s: %w", key, err)
	}

	mvcc.RecordRevision(d.resource, revision)

	return revision, nil
}

// writeOperation returns the name of the span of a write: a create with no expected revision, a delete with no value.
func writeOperation(expected int64, value []byte) string {
	switch {
	case expected == 0:
		return "postgresql.create"
	case value == nil:
		return "postgresql.delete"
	default:
		return "postgresql.update"
	}
}

// write is the transaction of a write: the next revision, then the entry with its event. No row is a conflict.
func (d *Driver) write(ctx context.Context, tx *sql.Tx, key string, value []byte, expected int64) (int64, error) {
	var revision int64

	lockWaitStart := time.Now()

	if err := tx.QueryRowContext(ctx, d.statements.incrementRevision).Scan(&revision); err != nil {
		return 0, fmt.Errorf("failed to increment the counter of the revisions: %w", err)
	}

	mvcc.ObserveWriteLockWait(d.resource, lockWaitStart)

	var (
		result sql.Result
		err    error
	)

	switch {
	case expected == 0:
		result, err = tx.ExecContext(ctx, d.statements.createEntry, []byte(key), value, revision, d.channel)
	case value == nil:
		result, err = tx.ExecContext(ctx, d.statements.deleteEntry, []byte(key), revision, expected, d.channel)
	default:
		result, err = tx.ExecContext(
			ctx,
			d.statements.updateEntry,
			[]byte(key),
			value,
			revision,
			expected,
			d.channel,
		)
	}

	if err != nil {
		return 0, fmt.Errorf("failed to store the entry of the revision %d: %w", revision, err)
	}

	written, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to read the result of the write: %w", err)
	}

	if written == 0 {
		return 0, mvcc.ErrConflict
	}

	return revision, nil
}

// keepEvents deletes the events older than eventRetention at each retentionPeriod, until ctx ends.
func (d *Driver) keepEvents(ctx context.Context) {
	ticker := time.NewTicker(retentionPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		if err := d.deleteExpiredEvents(ctx, eventRetention); err != nil && ctx.Err() == nil {
			retentionFailures.WithLabelValues(d.resource).Inc()
			klog.V(2).InfoS("Failed to delete the expired events", "resource", d.resource, "err", err)
		}
	}
}

// deleteExpiredEvents deletes the events before the oldest event that is younger than age, or all the events.
func (d *Driver) deleteExpiredEvents(ctx context.Context, age time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	if _, err := d.client.db.ExecContext(ctx, d.statements.deleteEvents, age.Seconds()); err != nil {
		return fmt.Errorf("failed to delete the events older than %s: %w", age, err)
	}

	return nil
}

// nonNil returns value, or an empty slice for nil: an entry always has a value.
func nonNil(value []byte) []byte {
	if value == nil {
		return []byte{}
	}

	return value
}
