package groupcommit

import (
	"context"
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// The default caps of a group.
const (
	// DefaultMaxWrites is the default of Options.MaxWrites.
	DefaultMaxWrites = 256

	// DefaultMaxBytes is the default of Options.MaxBytes: the largest value that the API accepts.
	DefaultMaxBytes = mvcc.MaxValueSize
)

// Options are the settings of the committers of a process.
type Options struct {
	// MaxWrites is the most writes of a group.
	MaxWrites int

	// MaxBytes is the most bytes of the values of a group. A group always takes its first write.
	MaxBytes int

	// Timeout is the longest time of a write: its wait in the queue and the commit of its group.
	Timeout time.Duration

	// Shutdown closes at the start of the shutdown of the process, or is nil.
	Shutdown <-chan struct{}

	// ShutdownDelay is the time after the start of the shutdown in which the committer still commits.
	ShutdownDelay time.Duration
}

// Writer is the part of a driver that writes a group in one transaction.
type Writer interface {
	// WriteGroup commits the writes of the group that pass Check, and returns the first revision, or 0 for no write.
	WriteGroup(ctx context.Context, group *Group) (int64, error)
}

// result is the revision of a write, or its error.
type result struct {
	// revision is the revision of the write.
	revision int64

	// err is the error of the write.
	err error
}
