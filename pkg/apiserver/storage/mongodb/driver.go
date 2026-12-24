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
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// storageName names MongoDB in the list metrics of the stores.
const storageName = "mongodb"

// revisionID is the ID of the document of the counter in <resource>_meta.
const revisionID = "revision"

// sharedTimes is the number of the slots of cluster times in the document of the counter.
const sharedTimes = 1024

// slotDelay is the wait of the pending slots of a process for its next write, before the timer records them.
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
)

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

	// writeMu serializes the writes of the resource in the process, and guards pending, flush and closed.
	writeMu sync.Mutex

	// times are the cluster times of the last revisions that the driver saw. A watch starts its change stream there.
	times clusterTimes

	// shared is the number of the slots in the document of the counter: sharedTimes, or fewer in a spec.
	shared int64

	// delay is the wait of the pending slots for the next write: slotDelay, or another delay in a spec.
	delay time.Duration

	// pending are the slots of the last write that the document of the counter does not have yet.
	pending []slotTime

	// flush is the timer of pending.
	flush *time.Timer

	// closed tells that Close ran: a write then sets no timer.
	closed bool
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

// NewDecorator returns a generic.StorageDecorator that keeps each resource in its collections in the database.
func NewDecorator(client *mongo.Client, database string) generic.StorageDecorator {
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
			return Open(context.Background(), client, database, config.GroupResource.Resource)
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

// Open returns the driver of resource in the database, and creates its collections and its counter when needed.
func Open(ctx context.Context, client *mongo.Client, database, resource string) (*Driver, error) {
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
	}

	if err := driver.bootstrap(ctx); err != nil {
		return nil, fmt.Errorf("failed to prepare the MongoDB database %s: %w", database, err)
	}

	registerSeries(resource)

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

// Close implements mvcc.Driver: it stops the timer and records the pending slots, with no error for a failed record.
func (d *Driver) Close() error {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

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

// Get implements mvcc.Driver. One snapshot reads the counter and the entry.
func (d *Driver) Get(ctx context.Context, key string) (*mvcc.Entry, int64, error) {
	var (
		result   *mvcc.Entry
		revision int64
	)

	_, err := d.snapshot(ctx, nil, func(ctx context.Context) error {
		var err error
		if revision, err = readCounter(ctx, d.meta); err != nil {
			return fmt.Errorf("failed to read the current revision: %w", err)
		}

		var stored object

		err = d.objects.FindOne(ctx, bson.D{{Key: fieldID, Value: encodeKey(key)}}).Decode(&stored)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("failed to find the document of the key: %w", err)
		}

		if result, err = stored.entry(); err != nil {
			return fmt.Errorf("failed to read the document of the key: %w", err)
		}

		return nil
	})
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get the entry: %w", err)
	}

	return result, revision, nil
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

// transactionOptions are the options of a write: snapshot reads, majority writes, on the primary.
var transactionOptions = options.Transaction().
	SetReadConcern(readconcern.Snapshot()).
	SetWriteConcern(writeconcern.Majority()).
	SetReadPreference(readpref.Primary())

// Write implements mvcc.Driver with one transaction, and makes the two times of the write the pending slots.
func (d *Driver) Write(
	ctx context.Context,
	key string,
	value []byte,
	expected int64,
	previous mvcc.Previous,
) (int64, error) {
	if expected == 0 && value == nil {
		return 0, errors.New("a create needs a value")
	}

	if len(value) > mvcc.MaxValueSize {
		return 0, mvcc.ErrTooLarge
	}

	lockWaitStart := time.Now()

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	mvcc.ObserveWriteLockWait(d.resource, lockWaitStart)

	session, err := d.client.StartSession()
	if err != nil {
		return 0, fmt.Errorf("failed to start the session of the write: %w", err)
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	result, err := d.withTransaction(ctx, session, func(ctx context.Context) (any, error) {
		return d.write(ctx, encodeKey(key), value, expected, previous)
	})
	sentCommits := commits.take(session.ID())

	if err != nil {
		return 0, fmt.Errorf("failed to write %s: %w", key, err)
	}

	committed, ok := result.(written)
	if !ok {
		return 0, fmt.Errorf("the transaction of a write returned %T, not a revision", result)
	}

	d.times.add(writeTimes, committed.revision, committed.from)
	mvcc.RecordRevision(d.resource, committed.revision)

	var slots []slotTime
	if !committed.from.IsZero() {
		slots = append(slots, slotTime{revision: committed.revision - 1, at: committed.from})
	}

	if at := session.OperationTime(); at != nil && sentCommits == 1 {
		slots = append(slots, slotTime{revision: committed.revision, at: *at})
	}

	d.setPending(slots)

	return committed.revision, nil
}

// withTransaction runs transaction with the options of a write, and counts each run after the first one.
func (d *Driver) withTransaction(
	ctx context.Context,
	session *mongo.Session,
	transaction func(ctx context.Context) (any, error),
) (any, error) {
	runs := 0
	countedTransaction := func(ctx context.Context) (any, error) {
		runs++

		return transaction(ctx)
	}

	result, err := session.WithTransaction(ctx, countedTransaction, transactionOptions)

	if runs > 1 {
		transactionRetries.WithLabelValues(d.resource).Add(float64(runs - 1))
	}

	if err != nil {
		return nil, fmt.Errorf("failed to run the transaction: %w", err)
	}

	return result, nil
}

// setPending makes slots the pending slots, and starts the timer that records them. The caller holds writeMu.
func (d *Driver) setPending(slots []slotTime) {
	d.pending = slots
	if len(slots) > 0 {
		d.startFlush(d.delay)
	}
}

// startFlush starts the timer of the pending slots, unless Close ran. The caller holds writeMu.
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

// flushPending records the pending slots in the client timeout, unless a write or Close did it, and retries a failure.
func (d *Driver) flushPending() {
	d.writeMu.Lock()
	slots := d.pending
	d.writeMu.Unlock()

	err := d.recordSlots(context.Background(), slots)

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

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

// recordPending records and clears the pending slots in the client timeout, under writeMu.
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

// written is the result of the transaction of a write: its revision, and the operation time of its increment.
type written struct {
	// revision is the revision of the write.
	revision int64

	// from is the operation time of the increment: the state of exactly revision-1.
	from bson.Timestamp
}

// write is the transaction of a write of id: the increment of the counter, then the write of the entry.
func (d *Driver) write(
	ctx context.Context,
	id string,
	value []byte,
	expected int64,
	previous mvcc.Previous,
) (written, error) {
	incrementedValue := options.FindOneAndUpdate().
		SetReturnDocument(options.After).
		SetProjection(counterValue)

	var counter counterDocument

	err := d.meta.FindOneAndUpdate(ctx, counterFilter, d.increment(), incrementedValue).Decode(&counter)
	if err != nil {
		return written{}, fmt.Errorf("failed to increment the counter of the revisions: %w", err)
	}

	result := written{revision: counter.Value}

	session := mongo.SessionFromContext(ctx)
	if session != nil && session.OperationTime() != nil {
		result.from = *session.OperationTime()
	}

	switch {
	case expected == 0:
		err = d.create(ctx, id, value, result.revision)
	case previous.CreateRevision > 0 && (value != nil || previous.Value != nil):
		err = d.replace(ctx, id, value, expected, result.revision, previous)
	default:
		err = d.change(ctx, id, value, expected, result.revision)
	}

	if err != nil {
		return written{}, fmt.Errorf("failed to store the entry of the revision %d: %w", result.revision, err)
	}

	return result, nil
}

// increment returns the update of the counter: the increment, and the record of the pending slots with $max.
func (d *Driver) increment() bson.D {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: fieldValue, Value: int64(1)}}}}
	if len(d.pending) == 0 {
		return update
	}

	return append(update, bson.E{Key: "$max", Value: d.slotFields(d.pending)})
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

// create inserts the entry of a new key. A duplicate key tells that the key has an entry.
func (d *Driver) create(ctx context.Context, id string, value []byte, revision int64) error {
	_, err := d.objects.InsertOne(ctx, document(id, value, revision, revision, false))
	if mongo.IsDuplicateKeyError(err) {
		return mvcc.ErrConflict
	}

	if err != nil {
		return fmt.Errorf("failed to insert the document: %w", err)
	}

	return nil
}

// replace updates or deletes the entry of id with no read when its revisions match, else it returns mvcc.ErrConflict.
func (d *Driver) replace(
	ctx context.Context,
	id string,
	value []byte,
	expected int64,
	revision int64,
	previous mvcc.Previous,
) error {
	replacement := document(id, value, revision, previous.CreateRevision, false)
	if value == nil {
		replacement = document(id, previous.Value, revision, previous.CreateRevision, true)
	}

	unchanged := bson.D{
		{Key: fieldID, Value: id},
		{Key: fieldRev, Value: expected},
		{Key: fieldCreateRev, Value: previous.CreateRevision},
	}

	result, err := d.objects.ReplaceOne(ctx, unchanged, replacement)

	switch {
	case err != nil:
		return fmt.Errorf("failed to replace the document: %w", err)
	case result.MatchedCount == 0:
		return mvcc.ErrConflict
	case value != nil:
		return nil
	}

	_, err = d.objects.DeleteOne(ctx, bson.D{{Key: fieldID, Value: id}, {Key: fieldRev, Value: revision}})
	if err != nil {
		return fmt.Errorf("failed to delete the tombstone: %w", err)
	}

	return nil
}

// change updates or deletes the entry of id as replace does, after a read of its create revision and its last value.
func (d *Driver) change(ctx context.Context, id string, value []byte, expected, revision int64) error {
	var current object

	err := d.objects.FindOne(ctx, bson.D{{Key: fieldID, Value: id}}).Decode(&current)

	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		return mvcc.ErrConflict
	case err != nil:
		return fmt.Errorf("failed to find the document: %w", err)
	case current.Rev != expected:
		return mvcc.ErrConflict
	}

	previous := mvcc.Previous{CreateRevision: current.CreateRev, Value: current.Value}

	err = d.replace(ctx, id, value, expected, revision, previous)
	if err != nil {
		return fmt.Errorf("failed to replace the document that it found: %w", err)
	}

	return nil
}
