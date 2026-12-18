// Package mongodb is a driver of the storage layer mvcc on a replica set of MongoDB 8.0 or later. Only a replica set
// has transactions and change streams. Each resource has two collections: <resource>_meta holds the revision counter,
// and <resource>_objects holds each current entry.
//
// One transaction does each write, and it increments the counter first. Two writes conflict on the counter, so the
// revisions are dense, in commit order. A change stream on <resource>_objects feeds the watch. A read at an older
// revision and the start of a watch use recorded cluster times, with the rule of clusterTimes. The document of the
// counter also keeps the cluster times of the last revisions for each process: see sharedTimes.
package mongodb

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"sync"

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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// MaxValueSize is the largest value that the driver writes: the default limit of a request of etcd, 1.5 MiB. A
// document of MongoDB has a limit of 16 MiB.
const MaxValueSize = 3 << 19

// revisionID is the ID of the document of the counter in <resource>_meta.
const revisionID = "revision"

// sharedTimes is the number of the last revisions whose cluster times the document of the counter keeps.
//
// The transaction of a write reads the counter at the time of its snapshot, before it increments the counter. Two
// writes conflict on the counter, so no other write commits between that time and the commit. Thus the state at that
// time is exactly the revision before the write. The transaction records that pair in the slot of the revision in the
// document: the revision modulo sharedTimes. Each process can then read the state of each of the last sharedTimes
// revisions, while MongoDB keeps its snapshot. For example, a replica continues a list that another replica started.
const sharedTimes = 1024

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

	meta, objects *mongo.Collection

	// counter reads the counter of the revisions with the read concern linearizable.
	counter *mongo.Collection

	// writeMu serializes the writes of the resource in the process: each resource has its own Driver. Thus the
	// process does not abort its own transactions on the counter of the resource. The transactions of other processes
	// still conflict on the counter, and MongoDB runs them again.
	writeMu sync.Mutex

	// times are the cluster times of the last revisions that the driver saw. A watch starts its change stream there.
	times clusterTimes

	// shared is the number of the slots of the cluster times in the document of the counter: sharedTimes. A spec
	// sets fewer.
	shared int64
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
	db := client.Database(database)
	d := &Driver{
		client:  client,
		meta:    db.Collection(resource + metaSuffix),
		objects: db.Collection(resource + objectsSuffix),
		counter: db.Collection(resource+metaSuffix,
			options.Collection().SetReadConcern(readconcern.Linearizable())),
		shared: sharedTimes,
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

// Close implements mvcc.Driver. It does not disconnect the client. The change stream of a watch closes when its watch
// ends.
func (d *Driver) Close() error {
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
	return readCounter(ctx, d.counter)
}

// transactionOptions are the options of a write: snapshot reads, majority writes, on the primary.
var transactionOptions = options.Transaction().SetReadConcern(readconcern.Snapshot()).
	SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())

// Write implements mvcc.Driver. One transaction increments the counter, and does the compare-and-swap of the entry. A
// failed compare aborts the transaction, so it takes no revision. It returns mvcc.ErrConflict, and the driver of
// MongoDB does not run the transaction again: the layer reads the entry again first. The driver runs a transaction
// again after a conflict with a transaction of another process.
//
// The driver records the time of the snapshot of the transaction for the revision of the write. That time is before
// the commit, so a watch from the revision can start there. The transaction also writes that time to the document of
// the counter, for the revision before the write: see sharedTimes.
func (d *Driver) Write(ctx context.Context, key string, value []byte, expected int64) (int64, error) {
	if expected == 0 && value == nil {
		return 0, errors.New("a create needs a value")
	}

	if len(value) > MaxValueSize {
		return 0, errTooLarge
	}

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	session, err := d.client.StartSession()
	if err != nil {
		return 0, err
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	result, err := session.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		return d.write(ctx, encodeKey(key), value, expected)
	}, transactionOptions)
	if err != nil {
		return 0, err
	}

	w, ok := result.(written)
	if !ok {
		return 0, fmt.Errorf("the transaction of a write returned %T, not a revision", result)
	}

	d.times.add(writeTimes, w.revision, w.from)

	return w.revision, nil
}

// written is the result of the transaction of a write: its revision, and the time of the snapshot of the transaction.
type written struct {
	revision int64
	from     bson.Timestamp
}

// write is the transaction of a write of id. The operation time of a command in a transaction is the time of the
// snapshot of the transaction, before its commit.
func (d *Driver) write(ctx context.Context, id string, value []byte, expected int64) (written, error) {
	var counter counterDocument
	if err := d.meta.FindOneAndUpdate(ctx, bson.D{{Key: fieldID, Value: revisionID}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: fieldValue, Value: int64(1)}}}},
		options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(counterValue)).
		Decode(&counter); err != nil {
		return written{}, fmt.Errorf("failed to increment the counter of the revisions: %w", err)
	}

	w := written{revision: counter.Value}
	if session := mongo.SessionFromContext(ctx); session != nil && session.OperationTime() != nil {
		w.from = *session.OperationTime()
	}

	if err := d.shareTime(ctx, w.revision-1, w.from); err != nil {
		return written{}, err
	}

	var err error
	if expected == 0 {
		err = d.create(ctx, id, value, w.revision)
	} else {
		err = d.change(ctx, id, value, expected, w.revision)
	}

	return w, err
}

// shareTime writes the cluster time of the state of revision to its slot in the document of the counter. The
// transaction of the write after revision calls it. It writes nothing for no time.
func (d *Driver) shareTime(ctx context.Context, revision int64, at bson.Timestamp) error {
	if at.IsZero() {
		return nil
	}

	slot := bson.D{{Key: fieldRev, Value: revision}, {Key: fieldAt, Value: at}}
	if _, err := d.meta.UpdateOne(ctx, bson.D{{Key: fieldID, Value: revisionID}},
		bson.D{{Key: "$set", Value: bson.D{{Key: d.timeSlot(revision), Value: slot}}}}); err != nil {
		return fmt.Errorf("failed to record the cluster time of the revision %d: %w", revision, err)
	}

	return nil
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

// change updates or deletes the entry of id when its mod revision is expected. An update replaces the document, so the
// change event of the update has the whole document. A delete first replaces the document with its tombstone, then
// deletes it. The change event of the tombstone has the last value and the revision of the delete. The transaction
// reads the entry first, for its create revision and its last value.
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

	replacement := document(id, value, revision, current.CreateRev, false)
	if value == nil {
		replacement = document(id, current.Value, revision, current.CreateRev, true)
	}

	result, err := d.objects.ReplaceOne(ctx, bson.D{{Key: fieldID, Value: id}, {Key: fieldRev, Value: expected}},
		replacement)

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
