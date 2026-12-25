package mongodb

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// storageName names MongoDB in the list metrics of the stores.
const storageName = "mongodb"

// revisionID is the ID of the document of the counter in <resource>_meta.
const revisionID = "revision"

// sharedTimes is the number of the slots of cluster times in the document of the counter.
const sharedTimes = 1024

// slotDelay is the wait of the pending slots of a process for its next group, before the timer records them.
const slotDelay = 100 * time.Millisecond

// slotRetryDelay is the wait of the timer before it records a pending slot again, after a failed record.
const slotRetryDelay = time.Second

// The fields of the documents.
const (
	// fieldID is the ID of a document: the key of an entry in hex, or revisionID.
	fieldID = "_id"

	// fieldValue is the value of an entry, or of the counter.
	fieldValue = "value"

	// fieldRev is the mod revision of an entry, or the revision of a slot.
	fieldRev = "rev"

	// fieldCreateRev is the create revision of an entry.
	fieldCreateRev = "createRev"

	// fieldDeleted marks a tombstone.
	fieldDeleted = "deleted"

	// fieldTimes holds the slots of the cluster times in the document of the counter.
	fieldTimes = "times"

	// fieldAt is the cluster time of a slot.
	fieldAt = "at"

	// fieldCreatedAt is the time of the insert of an entry of the history: a BSON date that the TTL index reads.
	fieldCreatedAt = "createdAt"
)

// matchStage is the stage of a pipeline of MongoDB that selects documents.
const matchStage = "$match"

// The suffixes of the names of the collections of a resource.
const (
	// metaSuffix ends the name of the collection of the counter.
	metaSuffix = "_meta"

	// objectsSuffix ends the name of the collection of the entries.
	objectsSuffix = "_objects"
)

// The codes of the errors of MongoDB that the driver reads.
const (
	// codeNamespaceExists tells that a collection exists.
	codeNamespaceExists = 48

	// codeSnapshotTooOld tells that a read at a cluster time is older than the snapshot window of MongoDB.
	codeSnapshotTooOld = 239
)

// Driver is an mvcc.Driver on MongoDB for one resource.
type Driver struct {
	// client is the client of MongoDB, which the caller owns. Its timeout, --mongodb-timeout, limits each operation.
	client *mongo.Client

	// resource is the resource of the driver, in the labels of the metrics.
	resource string

	// meta is the collection <resource>_meta.
	meta *mongo.Collection

	// objects is the collection <resource>_objects.
	objects *mongo.Collection

	// counter reads the counter of the revisions with the read concern linearizable.
	counter *mongo.Collection

	// committer commits the writes of the resource in the process in groups.
	committer *groupcommit.Committer

	// pendingMu guards pending, flush and closed.
	pendingMu sync.Mutex

	// times are the cluster times of the last revisions that the driver saw. A watch starts its change stream there.
	times clusterTimes

	// shared is the number of the slots in the document of the counter: sharedTimes, or fewer in a spec.
	shared int64

	// delay is the wait of the pending slots for the next write: slotDelay, or another delay in a spec.
	delay time.Duration

	// pending are the slots of the last group that the document of the counter does not have yet.
	pending []slotTime

	// flush is the timer of pending.
	flush *time.Timer

	// closed tells that Close ran: a group then sets no timer.
	closed bool

	// history holds the retention and the clock of the history, or is nil for another resource.
	history *History

	// stopAgeReads stops the reads of the age of the oldest entry of the history.
	stopAgeReads context.CancelFunc

	// ageReads waits for the goroutine of the reads of the age.
	ageReads sync.WaitGroup
}

// slotTime is a revision and the cluster time of the state of exactly that revision.
type slotTime struct {
	// revision is the revision of the slot.
	revision int64

	// at is the cluster time of the state of exactly revision.
	at bson.Timestamp
}

var _ mvcc.Driver = &Driver{}

// object is the document of the current entry of a key in <resource>_objects, or of the tombstone of a delete.
type object struct {
	// Key is the ID of the document: the key of the entry in hex.
	Key string `bson:"_id"`

	// Value is the value of the entry.
	Value []byte `bson:"value"`

	// Rev is the mod revision of the entry.
	Rev int64 `bson:"rev"`

	// CreateRev is the create revision of the entry.
	CreateRev int64 `bson:"createRev"`

	// Deleted marks the tombstone of a delete: the last value, at the revision of the delete.
	Deleted bool `bson:"deleted,omitempty"`
}

// entry returns the entry of an object.
func (o *object) entry() (*mvcc.Entry, error) {
	key, err := decodeKey(o.Key)
	if err != nil {
		return nil, fmt.Errorf("failed to read the key of the entry: %w", err)
	}

	entry := &mvcc.Entry{
		Key:            key,
		Value:          nonNil(o.Value),
		ModRevision:    o.Rev,
		CreateRevision: o.CreateRev,
	}

	return entry, nil
}

// document returns the document of an entry of id. A deleted document is a tombstone.
func document(id string, value []byte, revision, created int64, deleted bool) bson.D {
	doc := bson.D{
		{Key: fieldID, Value: id},
		{Key: fieldValue, Value: bson.Binary{Data: nonNil(value)}},
		{Key: fieldRev, Value: revision},
		{Key: fieldCreateRev, Value: created},
	}
	if deleted {
		doc = append(doc, bson.E{Key: fieldDeleted, Value: true})
	}

	return doc
}

// counterDocument is the document of the counter in <resource>_meta. The reads of the value leave out the times.
type counterDocument struct {
	// Value is the value of the counter: the current revision.
	Value int64 `bson:"value"`
}

// timesDocument is the document of the counter in <resource>_meta, with the slots that a read asks for.
type timesDocument struct {
	// Times holds the slots, by their number in decimal.
	Times map[string]sharedTime `bson:"times"`
}

// sharedTime is a slot of the document of the counter: the cluster time of the state of exactly a revision.
type sharedTime struct {
	// Rev is the revision of the slot.
	Rev int64 `bson:"rev"`

	// At is the cluster time of the state of exactly Rev.
	At bson.Timestamp `bson:"at"`
}

// counterAndEntry is the result of the read of a Get: the value of the counter, and the document of the key or none.
type counterAndEntry struct {
	// Value is the value of the counter: the current revision.
	Value int64 `bson:"value"`

	// Entries holds the document of the key, or nothing for no entry.
	Entries []object `bson:"entries"`
}

// counterFilter selects the document of the counter in <resource>_meta.
var counterFilter = bson.D{{Key: fieldID, Value: revisionID}}

// counterValue is the projection of a read of the value of the counter.
var counterValue = bson.D{{Key: fieldValue, Value: 1}}

// timeSlot returns the field of the slot of revision in the document of the counter, such as times.17.
func (d *Driver) timeSlot(revision int64) string {
	return fmt.Sprintf("%s.%d", fieldTimes, revision%d.shared)
}

// encodeKey returns the key as the ID of its document: the bytes of the key in lowercase hex.
func encodeKey(key string) string {
	return hex.EncodeToString([]byte(key))
}

// Locate implements mvcc.Driver: it names the _id of key and the collection <database>.<resource>_objects.
func (d *Driver) Locate(key string) string {
	collection := d.objects.Database().Name() + "." + d.objects.Name()

	return fmt.Sprintf("the _id %q in the MongoDB collection %q", encodeKey(key), collection)
}

// decodeKey returns the key of the ID of a document.
func decodeKey(id string) (string, error) {
	key, err := hex.DecodeString(id)
	if err != nil {
		return "", fmt.Errorf("failed to decode the ID %q of a document: %w", id, err)
	}

	return string(key), nil
}

// nonNil returns value, or an empty slice for nil: an entry always has a value.
func nonNil(value []byte) []byte {
	if value == nil {
		return []byte{}
	}

	return value
}

// NewDecorator returns a generic.StorageDecorator of the collections of each resource and of the TTL of the history.
func NewDecorator(
	client *mongo.Client,
	database string,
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
				return OpenHistory(context.Background(), client, database, groupOptions, history)
			}

			return Open(context.Background(), client, database, config.GroupResource.Resource, groupOptions)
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

// Open returns the driver of resource in the database, with its committer, and creates its collections when needed.
func Open(
	ctx context.Context,
	client *mongo.Client,
	database string,
	resource string,
	groupOptions groupcommit.Options,
) (*Driver, error) {
	return newDriver(ctx, client, database, resource, groupOptions, nil)
}

// OpenHistory returns the driver of the history in the database, with the TTL index that deletes its old entries.
func OpenHistory(
	ctx context.Context,
	client *mongo.Client,
	database string,
	groupOptions groupcommit.Options,
	history History,
) (*Driver, error) {
	return newDriver(ctx, client, database, history.Resource.Resource, groupOptions, &history)
}

// newDriver returns the driver of resource in the database, with the history or nil, after the bootstrap.
func newDriver(
	ctx context.Context,
	client *mongo.Client,
	database string,
	resource string,
	groupOptions groupcommit.Options,
	history *History,
) (*Driver, error) {
	RegisterMetrics()

	mongoDatabase := client.Database(database)
	linearizableReads := options.Collection().SetReadConcern(readconcern.Linearizable())
	driver := &Driver{
		client:   client,
		resource: resource,
		meta:     mongoDatabase.Collection(resource + metaSuffix),
		objects:  mongoDatabase.Collection(resource + objectsSuffix),
		counter:  mongoDatabase.Collection(resource+metaSuffix, linearizableReads),
		shared:   sharedTimes,
		delay:    slotDelay,
		history:  history,
	}

	if err := driver.bootstrap(ctx); err != nil {
		return nil, fmt.Errorf("failed to prepare the MongoDB database %s: %w", database, err)
	}

	registerSeries(resource)

	ageCtx, stopAgeReads := context.WithCancel(context.Background())
	driver.stopAgeReads = stopAgeReads

	if history != nil {
		if err := driver.createTTLIndex(ctx); err != nil {
			stopAgeReads()

			return nil, fmt.Errorf("failed to prepare the TTL index of the history: %w", err)
		}

		driver.ageReads.Go(func() { driver.readAges(ageCtx) })
	}

	driver.committer = groupcommit.New(resource, driver, groupOptions)

	return driver, nil
}

// bootstrap creates the collections and the document of the counter that do not exist. The counter starts at 1.
func (d *Driver) bootstrap(ctx context.Context) error {
	for _, suffix := range []string{metaSuffix, objectsSuffix} {
		err := d.meta.Database().CreateCollection(ctx, d.resource+suffix)

		var commandErr mongo.CommandError

		collectionExists := errors.As(err, &commandErr) && commandErr.Code == codeNamespaceExists
		if err != nil && !collectionExists {
			return fmt.Errorf("failed to create the collection %s: %w", d.resource+suffix, err)
		}
	}

	createCounter := bson.D{{Key: "$setOnInsert", Value: bson.D{{Key: fieldValue, Value: int64(1)}}}}

	_, err := d.meta.UpdateOne(ctx, counterFilter, createCounter, options.UpdateOne().SetUpsert(true))
	if err != nil {
		return fmt.Errorf("failed to create the counter of the revisions: %w", err)
	}

	return nil
}

// Close implements mvcc.Driver: it stops the committer, the timer and the reads of the age, and records the slots.
func (d *Driver) Close() error {
	d.committer.Close()
	d.stopAgeReads()
	d.ageReads.Wait()

	d.pendingMu.Lock()
	defer d.pendingMu.Unlock()

	d.closed = true
	if d.flush != nil {
		d.flush.Stop()
	}

	d.recordPending()

	return nil
}

// snapshot runs read on one majority snapshot, at the cluster time at or the newest, and returns its time.
func (d *Driver) snapshot(
	ctx context.Context,
	at *bson.Timestamp,
	read func(ctx context.Context) error,
) (bson.Timestamp, error) {
	sessionOptions := options.Session().SetSnapshot(true)
	if at != nil {
		sessionOptions.SetSnapshotTime(*at)
	}

	session, err := d.client.StartSession(sessionOptions)
	if err != nil {
		return bson.Timestamp{}, fmt.Errorf("failed to start the session of the snapshot: %w", err)
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	if err := read(mongo.NewSessionContext(ctx, session)); err != nil {
		return bson.Timestamp{}, fmt.Errorf("failed to read in the snapshot: %w", err)
	}

	return session.SnapshotTime(), nil
}

// readCounter returns the value of the counter in a collection of meta.
func readCounter(ctx context.Context, collection *mongo.Collection) (int64, error) {
	var document counterDocument

	err := collection.FindOne(ctx, counterFilter, options.FindOne().SetProjection(counterValue)).Decode(&document)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, fmt.Errorf("the collection %s has no counter", collection.Name())
	}

	if err != nil {
		return 0, fmt.Errorf("failed to find the counter in %s: %w", collection.Name(), err)
	}

	return document.Value, nil
}

// Get implements mvcc.Driver. One aggregation reads the counter and the entry, in one snapshot.
func (d *Driver) Get(ctx context.Context, key string) (*mvcc.Entry, int64, error) {
	var read counterAndEntry

	matchKey := bson.D{{Key: matchStage, Value: bson.D{{Key: fieldID, Value: encodeKey(key)}}}}
	entryOfKey := bson.D{
		{Key: "from", Value: d.objects.Name()},
		{Key: "pipeline", Value: mongo.Pipeline{matchKey}},
		{Key: "as", Value: "entries"},
	}
	pipeline := mongo.Pipeline{
		{{Key: matchStage, Value: counterFilter}},
		{{Key: "$project", Value: counterValue}},
		{{Key: "$lookup", Value: entryOfKey}},
	}

	_, err := d.snapshot(ctx, nil, func(ctx context.Context) error {
		cursor, err := d.meta.Aggregate(ctx, pipeline)
		if err != nil {
			return fmt.Errorf("failed to read the counter and the entry: %w", err)
		}
		defer closeCursor(ctx, cursor)

		if !cursor.Next(ctx) {
			return errors.Join(fmt.Errorf("the collection %s has no counter", d.meta.Name()), cursor.Err())
		}

		if err := cursor.Decode(&read); err != nil {
			return fmt.Errorf("failed to decode the counter and the entry: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get the entry: %w", err)
	}

	if len(read.Entries) == 0 {
		return nil, read.Value, nil
	}

	entry, err := read.Entries[0].entry()
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read the document of the key: %w", err)
	}

	return entry, read.Value, nil
}

// closeCursor closes a cursor, and only logs a failure: the server ends an abandoned cursor.
func closeCursor(ctx context.Context, cursor *mongo.Cursor) {
	if err := cursor.Close(context.WithoutCancel(ctx)); err != nil {
		klog.V(4).InfoS("Failed to close a cursor", "err", err)
	}
}

// Revision implements mvcc.Driver with a linearizable read, which is never older than a write that a client saw.
func (d *Driver) Revision(ctx context.Context) (int64, error) {
	current, err := readCounter(ctx, d.counter)
	if err != nil {
		return 0, fmt.Errorf("failed to read the revision with a linearizable read: %w", err)
	}

	mvcc.RecordRevision(d.resource, current)

	return current, nil
}

// EstimatedCount implements mvcc.Estimator from the metadata of <resource>_objects, with no scan of its documents.
func (d *Driver) EstimatedCount(ctx context.Context) (int64, error) {
	estimate, err := d.objects.EstimatedDocumentCount(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to estimate the documents of %s: %w", d.objects.Name(), err)
	}

	return estimate, nil
}

// setPending makes slots the pending slots, and starts the timer that records them. The caller holds pendingMu.
func (d *Driver) setPending(slots []slotTime) {
	d.pending = slots
	if len(slots) > 0 {
		d.startFlush(d.delay)
	}
}

// startFlush starts the timer of the pending slots, unless Close ran. The caller holds pendingMu.
func (d *Driver) startFlush(after time.Duration) {
	if d.closed {
		return
	}

	if d.flush == nil {
		d.flush = time.AfterFunc(after, d.flushPending)

		return
	}

	d.flush.Reset(after)
}

// flushPending records the pending slots in the client timeout, unless a group or Close did it, and retries a failure.
func (d *Driver) flushPending() {
	d.pendingMu.Lock()
	slots := d.pending
	d.pendingMu.Unlock()

	err := d.recordSlots(context.Background(), slots)

	d.pendingMu.Lock()
	defer d.pendingMu.Unlock()

	recordedElsewhere := !slices.Equal(d.pending, slots)

	switch {
	case recordedElsewhere:
	case err != nil:
		slotRecordFailures.WithLabelValues(d.resource).Inc()
		klog.V(2).InfoS("Failed to record the cluster times of revisions", "slots", len(slots), "err", err)
		d.startFlush(slotRetryDelay)
	default:
		d.pending = nil
	}
}

// recordPending records and clears the pending slots in the client timeout, under pendingMu.
func (d *Driver) recordPending() {
	if err := d.recordSlots(context.Background(), d.pending); err != nil {
		slotRecordFailures.WithLabelValues(d.resource).Inc()
		klog.V(2).InfoS("Failed to record the cluster times of revisions", "slots", len(d.pending), "err", err)

		return
	}

	d.pending = nil
}

// recordSlots records slots in the document of the counter with one update of $max (see slotFields).
func (d *Driver) recordSlots(ctx context.Context, slots []slotTime) error {
	if len(slots) == 0 {
		return nil
	}

	_, err := d.meta.UpdateOne(ctx, counterFilter, bson.D{{Key: "$max", Value: d.slotFields(slots)}})
	if err != nil {
		return fmt.Errorf("failed to record the slots in the counter: %w", err)
	}

	return nil
}

// slotFields returns the fields of slots for $max, with the later revision of two slots in one field.
func (d *Driver) slotFields(slots []slotTime) bson.D {
	latest := map[string]slotTime{}

	for _, slot := range slots {
		field := d.timeSlot(slot.revision)
		if known, ok := latest[field]; !ok || known.revision < slot.revision {
			latest[field] = slot
		}
	}

	fields := bson.D{}
	for _, field := range slices.Sorted(maps.Keys(latest)) {
		fields = append(fields, bson.E{Key: field, Value: sharedSlot(latest[field])})
	}

	return fields
}

// sharedSlot returns the document of a slot of the counter.
func sharedSlot(slot slotTime) bson.D {
	return bson.D{{Key: fieldRev, Value: slot.revision}, {Key: fieldAt, Value: slot.at}}
}

// sharedTimeOf returns the cluster time of the state of revision from its slot, and reports whether the slot has it.
func (d *Driver) sharedTimeOf(ctx context.Context, revision int64) (bson.Timestamp, bool, error) {
	slotProjection := options.FindOne().SetProjection(bson.D{{Key: d.timeSlot(revision), Value: 1}})

	var document timesDocument

	err := d.meta.FindOne(ctx, counterFilter, slotProjection).Decode(&document)
	if err != nil {
		return bson.Timestamp{}, false, fmt.Errorf("failed to read the cluster time of the revision %d: %w", revision, err)
	}

	slot, ok := document.Times[strconv.FormatInt(revision%d.shared, 10)]
	if !ok || slot.Rev != revision {
		return bson.Timestamp{}, false, nil
	}

	return slot.At, true, nil
}

// sharedTimeAt returns the time of the newest slot at or before the state of revision, and whether a slot has one.
func (d *Driver) sharedTimeAt(ctx context.Context, revision int64) (bson.Timestamp, bool, error) {
	allSlots := options.FindOne().SetProjection(bson.D{{Key: fieldTimes, Value: 1}})

	var document timesDocument

	err := d.meta.FindOne(ctx, counterFilter, allSlots).Decode(&document)
	if err != nil {
		return bson.Timestamp{}, false, fmt.Errorf("failed to read the slots of the cluster times: %w", err)
	}

	var newest sharedTime

	for _, slot := range document.Times {
		atOrBefore := slot.Rev > 0 && slot.Rev <= revision
		if atOrBefore && slot.Rev > newest.Rev {
			newest = slot
		}
	}

	return newest.At, newest.Rev > 0, nil
}
