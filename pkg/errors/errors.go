package errors

import "errors"

// The general kinds of the errors.
var (
	// ErrInvalid is a flag, a configuration, an input or a state that is not valid.
	ErrInvalid = errors.New("not valid")
	// ErrNotFound is an object or a file that does not exist.
	ErrNotFound = errors.New("not found")
	// ErrNotReady is a part that did not start, sync or load yet: a later try can pass.
	ErrNotReady = errors.New("not ready")
	// ErrUnavailable is a part that stopped or ended, or a read that did not complete.
	ErrUnavailable = errors.New("unavailable")
	// ErrUnsupported is a feature that the code does not support.
	ErrUnsupported = errors.New("not supported")
	// ErrForbidden is a call that the Role of its caller does not allow.
	ErrForbidden = errors.New("forbidden")
	// ErrRefused is a refusal, such as of a call by its Incident, or of the evictions by a PodDisruptionBudget.
	ErrRefused = errors.New("refused")
	// ErrConflict is a change by another writer, such as of a key after its read, or a name or a port in use.
	ErrConflict = errors.New("conflict")
	// ErrTimeout is a wait that ended before its work.
	ErrTimeout = errors.New("timed out")
)

// The revision errors of the storage, which give other errors of the storage contract.
var (
	// ErrTooOld is a revision older than the oldest revision that the driver keeps, or can watch from.
	ErrTooOld = errors.New("the revision is too old")
	// ErrFutureRevision is a revision newer than the current revision.
	ErrFutureRevision = errors.New("the revision is newer than the current revision")
	// ErrRetry tells an update or a delete of the storage to try again with the object that it read.
	ErrRetry = errors.New("retry with the current object")
)

// The errors of a write of the incident service for a node whose Incident it cannot write: each one has its label.
var (
	// ErrNoNode is a call for a Node that does not exist.
	ErrNoNode = errors.New("the Node does not exist")
	// ErrEarlierNode is an Incident that belongs to an earlier Node with the same name.
	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer.go: ErrEarlierNode
	ErrEarlierNode = errors.New("the Incident belongs to an earlier Node with the same name")
	// ErrDeleted is an Incident that is deleted, and waits for its finalizers.
	ErrDeleted = errors.New("the Incident is deleted, and waits for its finalizer")
)

// ErrOtherOwner is an object that another object of the kind of the owner controls: the remediation waits for it.
var ErrOtherOwner = errors.New("another object of the kind of the owner controls the existing object")

// The ends of a MongoDB change stream that the driver finds itself, which have their labels in the watch metrics.
var (
	// ErrClosedCursor tells that the server closed the cursor of the change stream.
	// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: errChangeStreamClosed
	ErrClosedCursor = errors.New("the server closed the cursor of the change stream")
	// ErrNewCursor tells that the change stream started again on a new cursor, as after a failover, with a gap.
	ErrNewCursor = errors.New("the change stream started again on a new cursor with no next revision")
)
