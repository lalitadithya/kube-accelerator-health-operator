// Package mongodb is a driver of the storage layer mvcc on a replica set of MongoDB 8.0 or later. Only a replica set
// has transactions and change streams. Each resource has two collections: <resource>_meta holds the revision counter,
// and <resource>_objects holds each current entry.
//
// One transaction does each write, and it increments the counter first. Two writes conflict on the counter, so the
// revisions are dense, in commit order. A change stream on <resource>_objects feeds the watch. A read at an older
// revision and the start of a watch use recorded cluster times, with the rule of clusterTimes. The document of the
// counter also keeps the cluster times of the last revisions for each process: see sharedTimes.
//
// An update and a create send three commands: the increment of the counter, the write of the entry, and the commit. A
// delete sends four: the tombstone is a replace, then a delete. The increment also records the cluster time of the
// last write of the process: see sharedTimes. The store gives the values of the entry that a write replaces: see
// mvcc.Previous. Thus the transaction reads nothing.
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
	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// MaxValueSize is the largest value that the driver writes: the default limit of a request of etcd, 1.5 MiB. A
// document of MongoDB has a limit of 16 MiB.
const MaxValueSize = 3 << 19

// revisionID is the ID of the document of the counter in <resource>_meta.
const revisionID = "revision"

// sharedTimes is the number of the slots of cluster times in the document of the counter.
//
// The write of revision R gives two pairs. Its transaction reads R-1 in its snapshot. The operation time of its
// increment comes after that snapshot and before its commit, and no other write commits in that time: the state of
// exactly R-1. The reply of its commit is the state of exactly R, but only when the client sent the commit once: a
// commit again answers with a later time. Thus the driver keeps that pair only for one commit (see commitMonitor). The
// slots keep the pairs: see slotDelay. A read that needs a slot before its record is ErrTooOld.
const sharedTimes = 1024

// slotDelay is the time for which the pending slots of a process wait for the next write of the process. Then a timer
// records them, but the timer reads them under writeMu, and a write can hold writeMu up to the client timeout. The
// increment and the timer record the slots with $max, so a late record never takes a slot back from a later revision
// (see slotFields).
const slotDelay = 100 * time.Millisecond

// slotRetryDelay is the wait of the timer before it records a pending slot again, after a failed record.
const slotRetryDelay = time.Second

// flushTimeout is the longest time of the write of a slot by the timer, or at Close.
const flushTimeout = 10 * time.Second

// The fields of the documents.
const (
	fieldID        = "_id"
	fieldValue     = "value"
	fieldRev       = "rev"
	fieldCreateRev = "createRev"
	fieldDeleted   = "deleted"
	fieldTimes     = "times"
	fieldAt        = "at"
)

// The suffixes of the names of the collections of a resource.
const (
	metaSuffix    = "_meta"
	objectsSuffix = "_objects"
)

// The codes of the errors of MongoDB that the driver reads.
const (
	// codeNamespaceExists tells that a collection exists.
	codeNamespaceExists = 48

	// codeSnapshotTooOld tells that a read at a cluster time is older than the snapshot window of MongoDB.
	codeSnapshotTooOld = 239
)

// errTooLarge is the error of a value larger than MaxValueSize. It has the code and the message of the error of etcd
// for a request that is too large. The handlers of k8s.io/apiserver then write the object again with no managedFields,
// as for etcd.
var errTooLarge = tooLargeError{}

// tooLargeError is the type of errTooLarge.
type tooLargeError struct{}

func (tooLargeError) Error() string {
	return "etcdserver: request is too large"
}

// Code returns the gRPC code of the error of etcd.
func (tooLargeError) Code() codes.Code {
	return codes.InvalidArgument
}

// Driver is an mvcc.Driver on MongoDB for one resource. The client belongs to the caller: Close
// does not disconnect it.
type Driver struct {
	client *mongo.Client

	// resource is the resource of the driver, in the labels of the metrics.
	resource string

	meta, objects *mongo.Collection

	// counter reads the counter of the revisions with the read concern linearizable.
	counter *mongo.Collection

	// writeMu serializes the writes of the resource in the process: each resource has its own Driver. Thus the
	// process does not abort its own transactions on the counter of the resource. The transactions of other processes
	// still conflict on the counter, and MongoDB runs them again. So does the update of the timer of the slots, which
	// runs out of writeMu. It also guards pending, flush and closed.
	writeMu sync.Mutex

	// times are the cluster times of the last revisions that the driver saw. A watch starts its change stream there.
	times clusterTimes

	// shared is the number of the slots of the cluster times in the document of the counter: sharedTimes. A spec
	// sets fewer.
	shared int64

	// delay is the wait of a pending slot for the next write: slotDelay. A spec sets another delay.
	delay time.Duration

	// pending are the slots of the last write of the process that the document of the counter does not have yet.
	// The next write records them in its increment, or flush records them after delay.
	pending []slotTime

	// flush is the timer of pending.
	flush *time.Timer

	// closed tells that Close ran: a write then sets no timer.
	closed bool
}

// slotTime is a revision and the cluster time of the state of exactly that revision.
type slotTime struct {
	revision int64
	at       bson.Timestamp
}

var _ mvcc.Driver = &Driver{}

// object is the document of the current entry of a key in <resource>_objects, or of the tombstone of a delete.
type object struct {
	Key       string `bson:"_id"`
	Value     []byte `bson:"value"`
	Rev       int64  `bson:"rev"`
	CreateRev int64  `bson:"createRev"`

	// Deleted marks the tombstone of a delete: the last value, at the revision of the delete. The transaction of the
	// delete then deletes the document, so a read never finds a tombstone.
	Deleted bool `bson:"deleted,omitempty"`
}

// entry returns the entry of an object.
func (o *object) entry() (*mvcc.Entry, error) {
	key, err := decodeKey(o.Key)
	if err != nil {
		return nil, err
	}

	return &mvcc.Entry{Key: key, Value: nonNil(o.Value), ModRevision: o.Rev, CreateRevision: o.CreateRev}, nil
}

// document returns the document of an entry of id. A deleted document is a tombstone.
func document(id string, value []byte, revision, created int64, deleted bool) bson.D {
	doc := bson.D{{Key: fieldID, Value: id}, {Key: fieldValue, Value: bson.Binary{Data: nonNil(value)}},
		{Key: fieldRev, Value: revision}, {Key: fieldCreateRev, Value: created}}
	if deleted {
		doc = append(doc, bson.E{Key: fieldDeleted, Value: true})
	}

	return doc
}

// counterDocument is the document of the counter in <resource>_meta. The reads of the value leave out the times.
type counterDocument struct {
	Value int64 `bson:"value"`
}

// timesDocument is the document of the counter in <resource>_meta, with the slots of the cluster times that a read
// asks for. The name of a slot is its number in decimal.
type timesDocument struct {
	Times map[string]sharedTime `bson:"times"`
}

// sharedTime is a slot of the document of the counter: the cluster time of the state of exactly a revision.
type sharedTime struct {
	Rev int64          `bson:"rev"`
	At  bson.Timestamp `bson:"at"`
}

// counterValue is the projection of a read of the value of the counter.
var counterValue = bson.D{{Key: fieldValue, Value: 1}}

// timeSlot returns the field of the slot of revision in the document of the counter, such as times.17.
func (d *Driver) timeSlot(revision int64) string {
	return fmt.Sprintf("%s.%d", fieldTimes, revision%d.shared)
}

// encodeKey returns the key as the ID of its document: the bytes of the key in lowercase hex. MongoDB compares strings
// by their UTF-8 bytes, but a string of BSON must be UTF-8, and binary data sorts by its length first. The hex form
// keeps the byte order of each key, also of a key that is not UTF-8, as the layer and its tests need.
func encodeKey(key string) string {
	return hex.EncodeToString([]byte(key))
}

// Locate implements mvcc.Driver. The entry of key is the document with the _id encodeKey(key) in the collection
// <resource>_objects. The name has the form <database>.<collection> of MongoDB.
func (d *Driver) Locate(key string) string {
	return fmt.Sprintf("the _id %q in the MongoDB collection %q", encodeKey(key),
		d.objects.Database().Name()+"."+d.objects.Name())
}

// decodeKey returns the key of the ID of a document.
func decodeKey(id string) (string, error) {
	key, err := hex.DecodeString(id)
	if err != nil {
		return "", fmt.Errorf("the ID %q of a document is not a key in hex: %w", id, err)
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

// NewDecorator returns a generic.StorageDecorator that keeps each resource of a registry in the database of client,
// in the collections of the name of the resource. The client belongs to the caller: the destroy function of a storage
// closes its driver, but not the client.
func NewDecorator(client *mongo.Client, database string) generic.StorageDecorator {
	return func(config *storagebackend.ConfigForResource, resourcePrefix string,
		keyFunc func(runtime.Object) (string, error), newFunc, newListFunc func() runtime.Object,
		getAttrsFunc storage.AttrFunc, triggerFuncs storage.IndexerFuncs, indexers *cache.Indexers) (
		storage.Interface, factory.DestroyFunc, error) {
		open := func() (mvcc.Driver, error) {
			return Open(context.Background(), client, database, config.GroupResource.Resource)
		}

		return mvcc.NewDecorator(open)(config, resourcePrefix, keyFunc, newFunc, newListFunc, getAttrsFunc,
			triggerFuncs, indexers)
	}
}

// Open returns the driver of resource in the database. It creates the collections and the document of the counter
// when they do not exist. Two processes can open a resource at the same time.
func Open(ctx context.Context, client *mongo.Client, database, resource string) (*Driver, error) {
	RegisterMetrics()

	db := client.Database(database)
	d := &Driver{
		client:   client,
		resource: resource,
		meta:     db.Collection(resource + metaSuffix),
		objects:  db.Collection(resource + objectsSuffix),
		counter: db.Collection(resource+metaSuffix,
			options.Collection().SetReadConcern(readconcern.Linearizable())),
		shared: sharedTimes,
		delay:  slotDelay,
	}

	if err := d.bootstrap(ctx, db, resource); err != nil {
		return nil, fmt.Errorf("failed to open the storage of %s in the MongoDB database %s: %w", resource, database,
			err)
	}

	return d, nil
}

// bootstrap creates the collections and the document of the counter that do not exist. The counter starts at 1.
func (d *Driver) bootstrap(ctx context.Context, db *mongo.Database, resource string) error {
	for _, suffix := range []string{metaSuffix, objectsSuffix} {
		err := db.CreateCollection(ctx, resource+suffix)

		var commandErr mongo.CommandError
		if err != nil && (!errors.As(err, &commandErr) || commandErr.Code != codeNamespaceExists) {
			return err
		}
	}

	_, err := d.meta.UpdateOne(ctx, bson.D{{Key: fieldID, Value: revisionID}}, bson.D{{Key: "$setOnInsert",
		Value: bson.D{{Key: fieldValue, Value: int64(1)}}}}, options.UpdateOne().SetUpsert(true))

	return err
}

// Close implements mvcc.Driver. It stops the timer of the pending slot, and records the slot. A failure of that write
// is not an error of Close: a read that needs the slot gets ErrTooOld. Close does not disconnect the client. The change
// stream of a watch closes when its watch ends.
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

// snapshot runs fn with a context of a new session with snapshot reads. Each read of fn reads the same majority
// snapshot of the database. The snapshot is at the cluster time at, or it is the newest snapshot for nil. It returns
// the cluster time of the snapshot.
func (d *Driver) snapshot(ctx context.Context, at *bson.Timestamp, fn func(ctx context.Context) error) (bson.Timestamp,
	error) {
	opts := options.Session().SetSnapshot(true)
	if at != nil {
		opts.SetSnapshotTime(*at)
	}

	session, err := d.client.StartSession(opts)
	if err != nil {
		return bson.Timestamp{}, err
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	if err := fn(mongo.NewSessionContext(ctx, session)); err != nil {
		return bson.Timestamp{}, err
	}

	return session.SnapshotTime(), nil
}

// readCounter returns the value of the counter in a collection of meta.
func readCounter(ctx context.Context, collection *mongo.Collection) (int64, error) {
	var document counterDocument
	if err := collection.FindOne(ctx, bson.D{{Key: fieldID, Value: revisionID}},
		options.FindOne().SetProjection(counterValue)).Decode(&document); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return 0, fmt.Errorf("the collection %s has no counter: open the storage again", collection.Name())
		}

		return 0, err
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
			return err
		}

		var o object

		err = d.objects.FindOne(ctx, bson.D{{Key: fieldID, Value: encodeKey(key)}}).Decode(&o)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}

		if err != nil {
			return err
		}

		result, err = o.entry()

		return err
	})

	return result, revision, err
}

// Revision implements mvcc.Driver. GetCurrentResourceVersion and the watch cache read the current revision, so it
// must not be older than a write that a client saw. A majority read on a primary that lost its role can be older, so
// the driver reads the counter with the read concern linearizable.
func (d *Driver) Revision(ctx context.Context) (int64, error) {
	current, err := readCounter(ctx, d.counter)
	if err == nil {
		revision.WithLabelValues(d.resource).Set(float64(current))
	}

	return current, err
}

// Backend names MongoDB in the list metrics of the store.
func (d *Driver) Backend() string {
	return subsystemMongoDB
}

// transactionOptions are the options of a write: snapshot reads, majority writes, on the primary.
var transactionOptions = options.Transaction().SetReadConcern(readconcern.Snapshot()).
	SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())

// Write implements mvcc.Driver. One transaction increments the counter, and does the compare-and-swap of the entry. A
// failed compare aborts the transaction, so it takes no revision. It returns mvcc.ErrConflict, and the driver of
// MongoDB does not run the transaction again: the layer reads the entry again first. The driver runs a transaction
// again after a conflict with a transaction of another process.
//
// The driver records the operation time of the increment for the revision of the write. That time is before the
// commit, so a watch from the revision can start there. The increment of the counter records the pending slots of the
// process, and the pairs of this write become the pending slots: see sharedTimes. An aborted transaction records no
// slot, so the pending slots stay.
func (d *Driver) Write(ctx context.Context, key string, value []byte, expected int64, previous mvcc.Previous) (int64,
	error) {
	if expected == 0 && value == nil {
		return 0, errors.New("a create needs a value")
	}

	if len(value) > MaxValueSize {
		return 0, errTooLarge
	}

	locked := time.Now()

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	d.observeLockWait(locked)

	session, err := d.client.StartSession()
	if err != nil {
		return 0, err
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	pending := d.pending

	result, err := d.withTransaction(ctx, session, func(ctx context.Context) (any, error) {
		return d.write(ctx, encodeKey(key), value, expected, previous, pending)
	})
	sentCommits := commits.take(session.ID())

	if err != nil {
		return 0, err
	}

	w, ok := result.(written)
	if !ok {
		return 0, fmt.Errorf("the transaction of a write returned %T, not a revision", result)
	}

	d.times.add(writeTimes, w.revision, w.from)
	revision.WithLabelValues(d.resource).Set(float64(w.revision))

	var slots []slotTime
	if !w.from.IsZero() {
		slots = append(slots, slotTime{revision: w.revision - 1, at: w.from})
	}

	if at := session.OperationTime(); at != nil && sentCommits == 1 {
		slots = append(slots, slotTime{revision: w.revision, at: *at})
	}

	d.setPending(slots)

	return w.revision, nil
}

// withTransaction runs fn in a transaction of the session with the options of a write, and counts each run of fn
// after the first one: MongoDB runs the transaction again after a conflict with a transaction of another process.
func (d *Driver) withTransaction(ctx context.Context, session *mongo.Session,
	fn func(ctx context.Context) (any, error)) (any, error) {
	runs := 0

	result, err := session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		runs++

		return fn(ctx)
	}, transactionOptions)

	if runs > 1 {
		transactionRetries.WithLabelValues(d.resource).Add(float64(runs - 1))
	}

	return result, err
}

// setPending makes slots the pending slots, and starts the timer that records them after delay. writeMu must be held.
func (d *Driver) setPending(slots []slotTime) {
	d.pending = slots
	if len(slots) > 0 {
		d.startFlush(d.delay)
	}
}

// startFlush starts the timer of the pending slot, unless Close ran. writeMu must be held.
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

// flushPending records the pending slots when no write of the process came within delay. It holds writeMu only to
// read and to clear pending, not during the update. So a write never waits for the update, also when MongoDB does not
// answer: it ends at its own client timeout. A write in that time records the same pairs in its increment, and the
// update keeps the later revision of each slot. After a failure, the timer tries again after slotRetryDelay, unless a
// write recorded the slots first.
func (d *Driver) flushPending() {
	d.writeMu.Lock()
	slots := d.pending
	d.writeMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()

	err := d.recordSlots(ctx, slots)

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	switch {
	case !slices.Equal(d.pending, slots):
		// A write recorded these slots in its increment, and started the timer of its own slots.
	case err != nil:
		slotRecordFailures.WithLabelValues(d.resource).Inc()
		klog.V(2).InfoS("Failed to record the cluster times of revisions", "slots", len(slots), "err", err)
		d.startFlush(slotRetryDelay)
	default:
		d.pending = nil
	}
}

// recordPending records the pending slots, and clears them when the record works. It reports whether no slot is
// pending. writeMu must be held: Close holds it, so no write comes after Close.
func (d *Driver) recordPending() bool {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()

	if err := d.recordSlots(ctx, d.pending); err != nil {
		slotRecordFailures.WithLabelValues(d.resource).Inc()
		klog.V(2).InfoS("Failed to record the cluster times of revisions", "slots", len(d.pending), "err", err)

		return false
	}

	d.pending = nil

	return true
}

// recordSlots records slots in the document of the counter with one update of $max (see slotFields).
func (d *Driver) recordSlots(ctx context.Context, slots []slotTime) error {
	if len(slots) == 0 {
		return nil
	}

	_, err := d.meta.UpdateOne(ctx, bson.D{{Key: fieldID, Value: revisionID}},
		bson.D{{Key: "$max", Value: d.slotFields(slots)}})

	return err
}

// slotFields returns the fields of slots for $max. $max keeps the later revision in each slot: MongoDB compares two
// documents field by field, and the revision is the first field of a slot. Thus a late record never takes a slot back
// from a later revision. Of two slots in one field, it gives the later one.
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
	revision int64
	from     bson.Timestamp
}

// write is the transaction of a write of id. The increment of the counter also records the pending slots. The
// operation time of a command in a transaction is the last applied time of the member when the command runs: after
// the snapshot of the transaction, and before its commit.
func (d *Driver) write(ctx context.Context, id string, value []byte, expected int64, previous mvcc.Previous,
	pending []slotTime) (written, error) {
	update := d.increment(pending)

	var counter counterDocument
	if err := d.meta.FindOneAndUpdate(ctx, bson.D{{Key: fieldID, Value: revisionID}}, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(counterValue)).
		Decode(&counter); err != nil {
		return written{}, fmt.Errorf("failed to increment the counter of the revisions: %w", err)
	}

	w := written{revision: counter.Value}
	if session := mongo.SessionFromContext(ctx); session != nil && session.OperationTime() != nil {
		w.from = *session.OperationTime()
	}

	var err error

	switch {
	case expected == 0:
		err = d.create(ctx, id, value, w.revision)
	case previous.CreateRevision > 0 && (value != nil || previous.Value != nil):
		err = d.replace(ctx, id, value, expected, w.revision, previous)
	default:
		err = d.change(ctx, id, value, expected, w.revision)
	}

	return w, err
}

// increment returns the update of the increment of the counter, which also records the pending slots with $max, as
// the timer does (see slotFields).
func (d *Driver) increment(pending []slotTime) bson.D {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: fieldValue, Value: int64(1)}}}}
	if len(pending) == 0 {
		return update
	}

	return append(update, bson.E{Key: "$max", Value: d.slotFields(pending)})
}

// sharedTimeOf returns the cluster time of the state of revision from the document of the counter, and reports
// whether the document has it. The slot of revision can hold a later revision, or nothing.
func (d *Driver) sharedTimeOf(ctx context.Context, revision int64) (bson.Timestamp, bool, error) {
	var document timesDocument
	if err := d.meta.FindOne(ctx, bson.D{{Key: fieldID, Value: revisionID}},
		options.FindOne().SetProjection(bson.D{{Key: d.timeSlot(revision), Value: 1}})).Decode(&document); err != nil {
		return bson.Timestamp{}, false, fmt.Errorf("failed to read the cluster time of the revision %d: %w", revision,
			err)
	}

	slot, ok := document.Times[strconv.FormatInt(revision%d.shared, 10)]
	if !ok || slot.Rev != revision {
		return bson.Timestamp{}, false, nil
	}

	return slot.At, true, nil
}

// create inserts the entry of a new key. A duplicate key tells that the key has an entry.
func (d *Driver) create(ctx context.Context, id string, value []byte, revision int64) error {
	_, err := d.objects.InsertOne(ctx, document(id, value, revision, revision, false))
	if mongo.IsDuplicateKeyError(err) {
		return mvcc.ErrConflict
	}

	return err
}

// replace updates or deletes the entry of id when its mod revision is expected and its create revision is the one of
// previous. It reads nothing: previous gives the create revision, and the last value of a delete. An update replaces
// the document, so the change event of the update has the whole document. A delete first replaces the document with
// its tombstone, then deletes it. The change event of the tombstone has the last value and the revision of the delete.
// A key with no document, another mod revision and another create revision all fail the filter: mvcc.ErrConflict.
func (d *Driver) replace(ctx context.Context, id string, value []byte, expected, revision int64,
	previous mvcc.Previous) error {
	replacement := document(id, value, revision, previous.CreateRevision, false)
	if value == nil {
		replacement = document(id, previous.Value, revision, previous.CreateRevision, true)
	}

	result, err := d.objects.ReplaceOne(ctx, bson.D{{Key: fieldID, Value: id}, {Key: fieldRev, Value: expected},
		{Key: fieldCreateRev, Value: previous.CreateRevision}}, replacement)

	switch {
	case err != nil:
		return err
	case result.MatchedCount == 0:
		return mvcc.ErrConflict
	case value != nil:
		return nil
	}

	_, err = d.objects.DeleteOne(ctx, bson.D{{Key: fieldID, Value: id}, {Key: fieldRev, Value: revision}})

	return err
}

// change updates or deletes the entry of id when its mod revision is expected, as replace does. The store did not give
// the create revision, or the last value of a delete, so the transaction reads the entry first.
func (d *Driver) change(ctx context.Context, id string, value []byte, expected, revision int64) error {
	var current object

	err := d.objects.FindOne(ctx, bson.D{{Key: fieldID, Value: id}}).Decode(&current)

	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		return mvcc.ErrConflict
	case err != nil:
		return err
	case current.Rev != expected:
		return mvcc.ErrConflict
	}

	return d.replace(ctx, id, value, expected, revision, mvcc.Previous{CreateRevision: current.CreateRev,
		Value: current.Value})
}
