package groupcommit

import (
	"context"
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// Write is one write of a group.
type Write struct {
	// Key is the key of the write.
	Key string

	// Value is the new value, or nil for a delete.
	Value []byte

	// Expected is the mod revision of the entry that the write replaces, or 0 for a create.
	Expected int64

	// Replaced is the stored entry that an update or a delete replaces, or nil for a create. Check sets it.
	Replaced *mvcc.Entry

	// ctx ends when the caller of the write stops to wait, at the latest at the timeout of the write.
	ctx context.Context

	// queued is the time at which the write entered the queue.
	queued time.Time

	// answer gets the result of the write, once.
	answer chan result

	// answered tells that the write got its result.
	answered bool
}

// reply gives the write its result.
func (w *Write) reply(revision int64, err error) {
	w.answer <- result{
		revision: revision,
		err:      err,
	}

	w.answered = true
}
