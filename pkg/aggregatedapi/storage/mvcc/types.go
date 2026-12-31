package mvcc

import (
	"context"
	"iter"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// MaxValueSize is the largest value that a driver writes: 1.5 MiB, the default limit of a kube-apiserver storage.
const MaxValueSize = 3 << 19

// Entry is the current value of a key in a Driver.
type Entry struct {
	// Key is the storage key of the object, such as /incidents/node-1.
	Key string

	// Value is the object from the codec. It has no resourceVersion.
	Value []byte

	// ModRevision is the revision of the last write of the key: the resourceVersion of the object.
	ModRevision int64
}

// Event is one write that a Driver sends to a watch.
type Event struct {
	// Type is watch.Added for a create, watch.Modified for an update, and watch.Deleted for a delete.
	Type watch.EventType

	// Revision is the revision of the write.
	Revision int64

	// Key is the key of the write.
	Key string

	// Value is the value after the write. For a delete, it is the last value before the delete.
	Value []byte
}

// RangeRequest selects the keys from Start, included, to End, excluded, in the byte order of the keys.
type RangeRequest struct {
	// Start is the first key of the range.
	Start string

	// End is the first key after the range. An empty End selects all the keys from Start.
	End string

	// Revision is the revision of the read, or 0 for the current revision.
	Revision int64

	// Limit is the largest number of entries in the response. 0 means no limit.
	Limit int64

	// Count asks for the number of keys in the range, also those after the limit.
	Count bool
}

// RangeResponse is the result of a RangeRequest.
type RangeResponse struct {
	// Entries are the entries of the range at the revision, in key order.
	Entries []Entry

	// Revision is the revision of the read: the revision of the request, or the current revision for 0.
	Revision int64

	// More tells that the range has more keys after the last entry.
	More bool

	// Count is the number of keys in the range at the revision, when the request asks for it.
	Count int64
}

// Driver stores the entries of the keys and a counter of revisions, and sends its writes to a watch as they commit.
type Driver interface {
	// Get returns the current entry of key, or nil for no entry, and the current revision, from one snapshot.
	Get(ctx context.Context, key string) (*Entry, int64, error)

	// Range returns the entries of a range at a revision from one snapshot, or ErrTooOld or ErrFutureRevision.
	Range(ctx context.Context, request RangeRequest) (*RangeResponse, error)

	// Revision returns the current revision, which is never older than a write that a client saw.
	Revision(ctx context.Context) (int64, error)

	// Write writes value at key, or deletes key for a nil value, when expected is its mod revision (0 for no entry).
	Write(ctx context.Context, key string, value []byte, expected int64) (int64, error)

	// Locate names the place of the entry of key in the database, such as the collection and the ID of its document.
	Locate(key string) string

	// Close releases the resources of the driver.
	Close() error

	// Watch returns the writes after the revision after in order, as they commit, and ends only with ctx or an error.
	Watch(ctx context.Context, after int64) iter.Seq2[Event, error]
}

// Estimator is a Driver that estimates the number of its entries from the metadata of the database, with no scan.
type Estimator interface {
	// EstimatedCount returns the estimate of the number of the entries.
	EstimatedCount(ctx context.Context) (int64, error)
}

// maxFilteredScan is the most entries that one list with a selector of an immutable resource reads.
const maxFilteredScan = 10 * sharedtypes.MaxListLimit

// The messages of the error Expired.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/errors.go
const (
	// listTooOld is the message of a list at a revision that is too old.
	listTooOld = "The resourceVersion for the provided list is too old."

	// watchTooOld is the message of a watch from a revision that is too old.
	watchTooOld = "The resourceVersion for the provided watch is too old."

	// continueExpired is the message of a continue token whose revision is too old.
	continueExpired = "The provided continue parameter is too old " +
		"to display a consistent list result. You can start a new list without " +
		"the continue parameter."
)

// The operations of a driver, in the labels of the metrics.
const (
	// operationGet is the label of a get.
	operationGet = "get"

	// operationRange is the label of a range.
	operationRange = "range"

	// operationRevision is the label of a read of the current revision.
	operationRevision = "revision"

	// operationWrite is the label of a write.
	operationWrite = "write"
)

// The errors of a request of a driver, in the labels of the metrics.
const (
	// errorConflict is the error of a write whose expected revision is not the current one.
	errorConflict = "conflict"

	// errorFutureRevision is the error of a read of a revision after the current one.
	errorFutureRevision = "future_revision"

	// errorOther is any other error.
	errorOther = "other"
)

// Config is the configuration of a Store for one resource.
type Config struct {
	// Codec encodes the objects for the driver.
	Codec runtime.Codec

	// ResourcePrefix is the start of each key of the resource, such as /incidents.
	ResourcePrefix string

	// GroupResource names the resource in the logs and in the errors.
	GroupResource schema.GroupResource

	// Storage names the database of the driver in the list metrics, such as mongodb or postgresql.
	Storage string

	// Immutable tells that the objects never change after their create, such as the IncidentReports.
	Immutable bool

	// Estimator estimates the number of the entries of an immutable resource for Stats, or is nil for a count.
	Estimator Estimator
}

// objState is the state of an object for an update or a delete.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go: objState
type objState struct {
	// obj is the object.
	obj runtime.Object

	// meta is the response meta of the object for the update function of the caller.
	meta *storage.ResponseMeta

	// rev is the mod revision of the object, or 0 when the key has no object.
	rev int64

	// data is the stored value of the object.
	data []byte
}

// resultBuffer is the number of events that a watch holds for its client.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/watcher.go: outgoingBufSize
const resultBuffer = 100

// The messages of the errors of a watch that the store does not serve.
const (
	// listNeeded is the message of a watch that asks for initial events, which the store does not send.
	listNeeded = "a watch of %s needs the resourceVersion of a list"

	// selectedUpdate is the message of a watch with a selector at an update: the store has no object before the update.
	selectedUpdate = "a watch of the storage with a selector cannot select an update"
)

// maxRevision is the largest revision: revisionOf bounds a resourceVersion to it, so that the conversion is safe.
const maxRevision = 1<<63 - 1
