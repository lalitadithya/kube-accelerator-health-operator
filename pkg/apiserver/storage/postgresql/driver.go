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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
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

	// retentionPeriod is the time between two runs of the retention: the events, the partitions and the table sizes.
	retentionPeriod = time.Minute

	// retentionBatch is the most events of one delete of the retention, which commits on its own.
	retentionBatch = 1000

	// retentionLock is the first key of the advisory lock of the retention. The second key is the table of the events.
	retentionLock int32 = 2026122402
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

// readCommitted is the isolation of each transaction that writes: with another one, a wait for a row lock fails.
var readCommitted = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// Driver is an mvcc.Driver on PostgreSQL for one resource.
type Driver struct {
	// client is the client of PostgreSQL, which the caller owns. Its timeout limits each operation.
	client *Client

	// resource is the resource of the driver, in the logs.
	resource string

	// objects is the quoted name of the table of the current entries, with its schema.
	objects string

	// events is the quoted name of the table of the events, with its schema.
	events string

	// channel is the channel of the notifications of the writes of the resource.
	channel string

	// keepalive is the wait of a watch with no notification before its ping: keepaliveInterval, or less in a spec.
	keepalive time.Duration

	// batch is the most events of one delete of the retention: retentionBatch, or less in a spec.
	batch int64

	// statements are the SQL of the file of the client, with the quoted names of the resource.
	statements *incidentv1alpha1.PostgreSQLStatementsSpec

	// committer commits the writes of the resource in the process in groups.
	committer *groupcommit.Committer

	// partitions are the weekly partitions of the entries of the history, or nil for another resource.
	partitions *partitions

	// stopRetention stops the goroutine that deletes the expired events.
	stopRetention context.CancelFunc

	// retention waits for the goroutine that deletes the expired events.
	retention sync.WaitGroup
}

var _ mvcc.Driver = &Driver{}

// NewDecorator returns a generic.StorageDecorator of the tables of each resource and of the partitions of the history.
func NewDecorator(
	client *Client,
	schema string,
	groupOptions groupcommit.Options,
	history History,
) generic.StorageDecorator {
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
			if config.GroupResource == history.Resource {
				return OpenHistory(context.Background(), client, schema, resourcePrefix, groupOptions, history)
			}

			return Open(context.Background(), client, schema, config.GroupResource.Resource, groupOptions)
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

// Open returns the driver of resource in the schema, with its committer, and creates its schema and tables when needed.
func Open(
	ctx context.Context,
	client *Client,
	schema string,
	resource string,
	groupOptions groupcommit.Options,
) (*Driver, error) {
	return newDriver(ctx, client, schema, resource, groupOptions, nil)
}

// OpenHistory returns the driver of the history in the schema, with a range partition of its entries for each week.
func OpenHistory(
	ctx context.Context,
	client *Client,
	schema string,
	resourcePrefix string,
	groupOptions groupcommit.Options,
	history History,
) (*Driver, error) {
	resource := history.Resource.Resource

	historyPartitions := &partitions{
		keyPrefix:    strings.TrimSuffix(resourcePrefix, "/") + "/",
		namePrefix:   resource + objectsSuffix + "_",
		quotedSchema: pq.QuoteIdentifier(schema),
		retention:    history.Retention,
		clock:        history.Clock,
	}
	historyPartitions.ranges.Store(&[]keyRange{})

	return newDriver(ctx, client, schema, resource, groupOptions, historyPartitions)
}

// newDriver returns the driver of resource in the schema, with the partitions of the history or nil, after its setup.
func newDriver(
	ctx context.Context,
	client *Client,
	schema string,
	resource string,
	groupOptions groupcommit.Options,
	historyPartitions *partitions,
) (*Driver, error) {
	RegisterMetrics()

	channel := schema + "." + resource
	identifiers := []string{schema, resource + eventsKeySuffix, channel}

	if historyPartitions != nil {
		identifiers = append(identifiers, historyPartitions.namePrefix+partitionDateLayout)
	}

	for _, name := range identifiers {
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
		events:     names.Replace("{events}"),
		channel:    channel,
		keepalive:  keepaliveInterval,
		batch:      retentionBatch,
		statements: withNames(client.statements, names),
		partitions: historyPartitions,
	}

	if err := driver.setup(ctx, names, schema); err != nil {
		return nil, fmt.Errorf("failed to prepare the tables of %s in the PostgreSQL schema %s: %w", resource, schema, err)
	}

	registerSeries(resource)

	if historyPartitions != nil {
		registerHistorySeries(resource)

		if err := driver.rotatePartitions(ctx); err != nil {
			return nil, fmt.Errorf("failed to rotate the weekly partitions of %s: %w", resource, err)
		}
	}

	retentionCtx, stopRetention := context.WithCancel(context.Background())
	driver.stopRetention = stopRetention
	driver.retention.Go(func() { driver.maintain(retentionCtx) })

	driver.committer = groupcommit.New(resource, driver, groupOptions)

	return driver, nil
}

// setup creates the absent schema, tables and counter under the advisory lock setupLock, then prepares the statements.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/datastore.go: withSetupLock
func (d *Driver) setup(ctx context.Context, names *strings.Replacer, schema string) error {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	conn, tx, err := d.client.begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin the transaction of the setup: %w", err)
	}
	defer release(conn)

	if err := d.createTables(ctx, tx, names, schema); err != nil {
		rollback(tx)

		return err
	}

	if err := prepareStatements(ctx, tx, d.statements); err != nil {
		rollback(tx)

		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit the setup: %w", err)
	}

	return nil
}

// createTables creates the schema and the tables of the names in tx when one does not exist, under setupLock.
func (d *Driver) createTables(ctx context.Context, tx *sql.Tx, names *strings.Replacer, schema string) error {
	if _, err := tx.ExecContext(ctx, d.statements.SetupLock, setupLock); err != nil {
		return fmt.Errorf("failed to take the lock of the setup: %w", err)
	}

	var complete bool

	err := tx.
		QueryRowContext(
			ctx,
			d.statements.TablesExist,
			names.Replace("{meta}"),
			d.objects,
			d.events,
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

	if err := tx.QueryRowContext(ctx, d.statements.SchemaExists, schema).Scan(&exists); err != nil {
		return fmt.Errorf("failed to find the schema: %w", err)
	}

	createObjects := d.statements.CreateObjects
	if d.partitions != nil {
		createObjects = d.statements.CreateHistoryObjects
	}

	statements := []string{
		d.statements.CreateMeta,
		d.statements.CreateCounter,
		createObjects,
		d.statements.CreateEvents,
		d.statements.CreateEventsKey,
	}
	if !exists {
		statements = append([]string{d.statements.CreateSchema}, statements...)
	}

	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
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

// Close implements mvcc.Driver: it stops the committer and the delete of the expired events. The client stays open.
func (d *Driver) Close() error {
	d.committer.Close()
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
		QueryRowContext(ctx, d.statements.ReadEntry, []byte(key)).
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

	if err := d.client.db.QueryRowContext(ctx, d.statements.ReadRevision).Scan(&revision); err != nil {
		return 0, fmt.Errorf("failed to read the revision: %w", err)
	}

	mvcc.RecordRevision(d.resource, revision)

	return revision, nil
}

// EstimatedCount implements mvcc.Estimator from the statistics of the table of the entries, with no scan of its rows.
func (d *Driver) EstimatedCount(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	var estimate int64

	if err := d.client.db.QueryRowContext(ctx, d.statements.EstimateObjects, d.objects).Scan(&estimate); err != nil {
		return 0, fmt.Errorf("failed to estimate the entries of %s: %w", d.objects, err)
	}

	return estimate, nil
}

// Write implements mvcc.Driver: the committer writes it in a group, whose transaction reads the entry that it replaces.
func (d *Driver) Write(ctx context.Context, key string, value []byte, expected int64) (revision int64, err error) {
	if expected == 0 && value == nil {
		return 0, errors.New("a create needs a value")
	}

	if len(value) > mvcc.MaxValueSize {
		return 0, mvcc.ErrTooLarge
	}

	unpartitionedCreate := d.partitions != nil && expected == 0 && !d.partitions.holds(key)
	if unpartitionedCreate {
		partitionMisses.WithLabelValues(d.resource).Inc()

		return 0, fmt.Errorf("no weekly partition of %s holds the key %s", d.objects, key)
	}

	ctx, span := tracing.Start(
		ctx,
		writeOperation(expected, value),
		resourceAttribute.String(d.resource),
		keyAttribute.String(key),
	)
	defer tracing.End(span, &err)

	return d.committer.Write(ctx, key, value, expected)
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

// WriteGroup implements groupcommit.Writer in one READ COMMITTED transaction, with no cancel of its commit.
func (d *Driver) WriteGroup(ctx context.Context, group *groupcommit.Group) (first int64, err error) {
	ctx, span := tracing.Start(ctx, "postgresql.write_group", resourceAttribute.String(d.resource))
	defer tracing.End(span, &err)

	conn, tx, err := d.client.begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin the transaction of the group: %w", err)
	}
	defer release(conn)

	first, last, err := d.writeGroup(ctx, tx, group)

	switch {
	case err != nil:
		rollback(tx)

		return 0, err
	case first == 0:
		rollback(tx)

		return 0, nil
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit the group: %w", err)
	}

	mvcc.RecordRevision(d.resource, last)

	return first, nil
}

// writeGroup locks the counter, reads the keys, checks and writes the writes, and returns the first and last revision.
func (d *Driver) writeGroup(ctx context.Context, tx *sql.Tx, group *groupcommit.Group) (int64, int64, error) {
	lockWaitStart := time.Now()

	var current int64

	if err := tx.QueryRowContext(ctx, d.statements.LockRevision).Scan(&current); err != nil {
		return 0, 0, fmt.Errorf("failed to take the row lock of the counter of the revisions: %w", err)
	}

	mvcc.ObserveWriteLockWait(d.resource, lockWaitStart)

	stored, err := d.storedEntries(ctx, tx, group.Keys())
	if err != nil {
		return 0, 0, fmt.Errorf("failed to read the keys of the group: %w", err)
	}

	passed := group.Check(stored)
	group.AnswerRefusals()

	if len(passed) == 0 {
		return 0, 0, nil
	}

	revisions := make([]int64, 0, len(passed))
	keys := make([][]byte, 0, len(passed))
	values := make([][]byte, 0, len(passed))
	deletes := make([]bool, 0, len(passed))
	createRevisions := make([]int64, 0, len(passed))
	replacedRevisions := make([]int64, 0, len(passed))
	revision := current + 1

	for _, write := range passed {
		createRevision := revision
		if write.Replaced != nil {
			createRevision = write.Replaced.CreateRevision
		}

		revisions = append(revisions, revision)
		keys = append(keys, []byte(write.Key))
		values = append(values, nonNil(write.Value))
		deletes = append(deletes, write.Value == nil)
		createRevisions = append(createRevisions, createRevision)
		replacedRevisions = append(replacedRevisions, write.Expected)

		revision++
	}

	_, err = tx.ExecContext(
		ctx,
		d.statements.WriteGroup,
		pq.Array(revisions),
		pq.Array(keys),
		pq.Array(values),
		pq.Array(deletes),
		pq.Array(createRevisions),
		pq.Array(replacedRevisions),
		d.channel,
	)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to store the entries and the events from the revision %d: %w", current+1, err)
	}

	return current + 1, revision - 1, nil
}

// storedEntries reads the mod revisions and the create revisions of the stored entries of the keys in tx, by key.
func (d *Driver) storedEntries(ctx context.Context, tx *sql.Tx, keys []string) (map[string]*mvcc.Entry, error) {
	encodedKeys := make([][]byte, 0, len(keys))
	for _, key := range keys {
		encodedKeys = append(encodedKeys, []byte(key))
	}

	rows, err := tx.QueryContext(ctx, d.statements.ReadGroupEntries, pq.Array(encodedKeys))
	if err != nil {
		return nil, fmt.Errorf("failed to read the entries: %w", err)
	}
	defer rows.Close()

	stored := make(map[string]*mvcc.Entry, len(keys))

	for rows.Next() {
		var (
			key   []byte
			entry mvcc.Entry
		)

		if err := rows.Scan(&key, &entry.ModRevision, &entry.CreateRevision); err != nil {
			return nil, fmt.Errorf("failed to read an entry: %w", err)
		}

		entry.Key = string(key)
		stored[entry.Key] = &entry
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the entries: %w", err)
	}

	return stored, nil
}

// maintain runs the retention at each retentionPeriod, until ctx ends.
func (d *Driver) maintain(ctx context.Context) {
	ticker := time.NewTicker(retentionPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		d.runRetention(ctx)
	}
}

// runRetention deletes the expired events, rotates the partitions of the history, and reads the table sizes.
func (d *Driver) runRetention(ctx context.Context) {
	if err := d.deleteExpiredEvents(ctx, eventRetention); err != nil && ctx.Err() == nil {
		retentionFailures.WithLabelValues(d.resource).Inc()
		klog.V(2).InfoS("Failed to delete the expired events", "resource", d.resource, "err", err)
	}

	if d.partitions != nil {
		if err := d.rotatePartitions(ctx); err != nil && ctx.Err() == nil {
			partitionFailures.WithLabelValues(d.resource).Inc()
			klog.V(2).InfoS("Failed to rotate the weekly partitions of the history", "resource", d.resource, "err", err)
		}
	}

	if err := d.readTableSizes(ctx); err != nil && ctx.Err() == nil {
		klog.V(2).InfoS("Failed to read the size of the tables", "resource", d.resource, "err", err)
	}
}

// deleteExpiredEvents deletes the events before the oldest event younger than age, or all, in batches that each commit.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/changelog_cleanup.go: changelogCleaner.deleteBatches
func (d *Driver) deleteExpiredEvents(ctx context.Context, age time.Duration) error {
	var boundary int64

	for {
		deleted, err := d.deleteEventBatch(ctx, age, &boundary)
		if err != nil {
			return err
		}

		if deleted < d.batch {
			return nil
		}
	}
}

// deleteEventBatch deletes one batch of the events before boundary, which it reads first when it is 0, under the lock.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/changelog_cleanup.go: changelogCleaner.deleteBatch
func (d *Driver) deleteEventBatch(ctx context.Context, age time.Duration, boundary *int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	conn, tx, err := d.client.begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to begin the delete of the expired events: %w", err)
	}
	defer release(conn)

	deleted, err := d.deleteLockedBatch(ctx, tx, age, boundary)
	if err != nil {
		rollback(tx)

		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit the delete of the expired events: %w", err)
	}

	return deleted, nil
}

// deleteLockedBatch deletes the batch in tx when tx gets the retention lock of the resource, or nothing: one deleter.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/changelog_cleanup.go: changelogCleaner.run
func (d *Driver) deleteLockedBatch(ctx context.Context, tx *sql.Tx, age time.Duration, boundary *int64) (int64, error) {
	var locked bool

	if err := tx.QueryRowContext(ctx, d.statements.RetentionLock, retentionLock, d.events).Scan(&locked); err != nil {
		return 0, fmt.Errorf("failed to take the lock of the retention: %w", err)
	}

	if !locked {
		klog.V(4).InfoS("Another replica deletes the expired events", "resource", d.resource)

		return 0, nil
	}

	if *boundary == 0 {
		err := tx.QueryRowContext(ctx, d.statements.ReadRetentionBoundary, age.Seconds()).Scan(boundary)
		if err != nil {
			return 0, fmt.Errorf("failed to read the oldest kept revision: %w", err)
		}
	}

	result, err := tx.ExecContext(ctx, d.statements.DeleteExpiredEvents, *boundary, d.batch)
	if err != nil {
		return 0, fmt.Errorf("failed to delete the events before the revision %d: %w", *boundary, err)
	}

	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to read the result of the delete of the expired events: %w", err)
	}

	return deleted, nil
}

// readTableSizes sets the metric of the size of the tables of the resource.
func (d *Driver) readTableSizes(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	var objectsSize, eventsSize int64

	err := d.client.db.
		QueryRowContext(ctx, d.statements.ReadTableSizes, d.objects, d.events).
		Scan(&objectsSize, &eventsSize)
	if err != nil {
		return fmt.Errorf("failed to read the size of the tables: %w", err)
	}

	tableSize.WithLabelValues(d.resource, tableObjects).Set(float64(objectsSize))
	tableSize.WithLabelValues(d.resource, tableEvents).Set(float64(eventsSize))

	return nil
}

// nonNil returns value, or an empty slice for nil: an entry always has a value.
func nonNil(value []byte) []byte {
	if value == nil {
		return []byte{}
	}

	return value
}
