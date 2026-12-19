package mvcc

import (
	"context"
	"errors"
	"iter"

	"k8s.io/apimachinery/pkg/watch"
)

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

	// CreateRevision is the create revision of the entry of the write. For a delete, it is the create revision of the
	// deleted entry.
	CreateRevision int64
}

// Previous is what the store knows of the entry that a write replaces: the entry at the expected revision, as a read
// gave it. With it, a driver can write with no read of its own. A zero field tells the driver nothing: the driver then
// reads the entry itself.
type Previous struct {
	// CreateRevision is the create revision of the entry, or 0 when the store does not know it.
	CreateRevision int64

	// Value is the value of the entry, or nil when the store does not know it. A delete keeps it in its tombstone, so
	// the event of the delete has it. It can be the same object in other bytes, such as an object of the watch cache
	// that the store encoded again.
	Value []byte
}

// RangeRequest selects the keys from Start, included, to End, excluded, in the byte order of the keys.
type RangeRequest struct {
	Start string

	// End is the first key after the range. An empty End selects all the keys from Start.
	End string

	// Revision is the revision of the read. 0 reads the current revision. A driver reads an older revision only when
	// it still has exactly that state. Else the error is ErrTooOld.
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

// The errors of a Driver. Store gives them the errors and the messages of etcd3.
var (
	// ErrConflict tells that the mod revision of the key is not the expected one.
	ErrConflict = errors.New("mvcc: the key changed after the read")

	// ErrTooOld tells that the driver does not have the state of an older revision, or cannot watch from it.
	ErrTooOld = errors.New("mvcc: the revision is too old")

	// ErrFutureRevision tells that a revision is newer than the current revision.
	ErrFutureRevision = errors.New("mvcc: the revision is newer than the current revision")
)

// Driver stores the entries of the keys and a counter of revisions, and sends its writes to a watch as they commit. It
// does not decode or check: Store does that. The revisions are dense. Each write gets the next revision in the same
// atomic step as the write. Thus the order of the revisions is the order of the commits. A new driver has the revision
// 1, as etcd.
//
// A driver keeps the value slices of a write. The caller does not change them after the write, and does not change
// the slices of a read.
type Driver interface {
	// Get returns the current entry of key, or nil when the key has no entry, and the current revision. Both come
	// from one snapshot.
	Get(ctx context.Context, key string) (*Entry, int64, error)

	// Range returns the entries of a range at a revision, from one snapshot. The error is ErrTooOld for an older
	// revision that the driver cannot read exactly, and ErrFutureRevision for a revision after the current revision.
	Range(ctx context.Context, request RangeRequest) (*RangeResponse, error)

	// Revision returns the current revision. It is never older than a write that a client saw.
	Revision(ctx context.Context) (int64, error)

	// Write writes value at key when expected is the mod revision of key, and returns the revision of the write. An
	// expected revision of 0 means that the key has no entry: the write creates it. A nil value deletes the entry. The
	// error is ErrConflict when the mod revision of key is not expected, and then the driver writes nothing. previous
	// is the entry at expected, as far as the store knows it. A driver that uses its create revision also compares it,
	// so a create revision of another entry gives ErrConflict.
	Write(ctx context.Context, key string, value []byte, expected int64, previous Previous) (int64, error)

	// Locate names the place of the entry of key in the database, such as the collection and the ID of its
	// document. The store puts it in an error that tells the operator to repair or remove the entry.
	Locate(key string) string

	// Close releases the resources of the driver.
	Close() error

	// Watch returns the writes after the revision after, in the order of their revisions, as they commit. The writes
	// of other processes come too. The sequence ends when ctx ends, or with an error when the watch cannot go on: the
	// watch cache then lists again. It never ends with no error while ctx runs. The error wraps ErrTooOld when the
	// driver cannot start at after.
	Watch(ctx context.Context, after int64) iter.Seq2[Event, error]
}

// ReadRevision returns the revision of a read at requested: the current revision for 0. The error is ErrFutureRevision
// for a revision after current, and ErrTooOld for a revision before oldest, the oldest revision that the driver can
// read exactly. A driver checks it in the snapshot of its read.
func ReadRevision(requested, current, oldest int64) (int64, error) {
	switch {
	case requested == 0:
		return current, nil
	case requested > current:
		return 0, ErrFutureRevision
	case requested < oldest:
		return 0, ErrTooOld
	default:
		return requested, nil
	}
}

// NewRangeResponse returns the response of a request with the entries of the range in key order. It keeps the first
// entries up to the limit of the request, and sets More when it drops entries. count is the number of the keys of the
// range, for a request that asks for it.
func NewRangeResponse(request RangeRequest, entries []Entry, revision, count int64) *RangeResponse {
	response := &RangeResponse{Entries: entries, Revision: revision}
	if request.Count {
		response.Count = count
	}

	if request.Limit > 0 && int64(len(entries)) > request.Limit {
		response.Entries, response.More = entries[:request.Limit], true
	}

	return response
}
