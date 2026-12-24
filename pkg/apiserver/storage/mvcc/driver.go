package mvcc

import (
	"context"
	"errors"
	"iter"

	"google.golang.org/grpc/codes"
	"k8s.io/apimachinery/pkg/watch"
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

	// CreateRevision is the revision of the write that created the key.
	CreateRevision int64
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

	// CreateRevision is the create revision of the entry of the write, also of the deleted entry of a delete.
	CreateRevision int64
}

// Previous is what the store knows of the entry that a write replaces, so that the driver needs no read of its own.
type Previous struct {
	// CreateRevision is the create revision of the entry, or 0 when the store does not know it.
	CreateRevision int64

	// Value is the value of the entry, or nil when the store does not know it.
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

// The errors of a Driver. Store converts them to the errors of the storage contract.
var (
	// ErrConflict tells that the mod revision of the key is not the expected one.
	ErrConflict = errors.New("mvcc: the key changed after the read")

	// ErrTooOld tells that the driver does not have the state of an older revision, or cannot watch from it.
	ErrTooOld = errors.New("mvcc: the revision is too old")

	// ErrFutureRevision tells that a revision is newer than the current revision.
	ErrFutureRevision = errors.New("mvcc: the revision is newer than the current revision")

	// ErrTooLarge tells that a value is over MaxValueSize: a driver returns it with no wrap, as the handlers expect it.
	ErrTooLarge error = tooLargeError{}
)

// tooLargeError is the type of ErrTooLarge.
type tooLargeError struct{}

// Error returns the message that the handlers of the API server expect for a request that is too large.
func (tooLargeError) Error() string {
	return "etcdserver: request is too large"
}

// Code returns the gRPC code that the handlers of the API server expect with the message.
func (tooLargeError) Code() codes.Code {
	return codes.InvalidArgument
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
	Write(ctx context.Context, key string, value []byte, expected int64, previous Previous) (int64, error)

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

// ReadRevision returns the revision of a read at requested, or current for 0. The driver keeps only current.
func ReadRevision(requested, current int64) (int64, error) {
	switch {
	case requested == 0:
		return current, nil
	case requested > current:
		return 0, ErrFutureRevision
	case requested < current:
		return 0, ErrTooOld
	default:
		return requested, nil
	}
}

// NewRangeResponse returns the response of a request: the entries up to its limit, and More when it drops entries.
func NewRangeResponse(request RangeRequest, entries []Entry, revision, count int64) *RangeResponse {
	response := &RangeResponse{Entries: entries, Revision: revision}
	if request.Count {
		response.Count = count
	}

	if request.Limit > 0 && int64(len(entries)) > request.Limit {
		response.Entries = entries[:request.Limit]
		response.More = true
	}

	return response
}
