package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/klog/v2"
)

// DefaultDatabaseProbePeriod is the time between two reads of the database for /readyz, and the timeout of a read.
const DefaultDatabaseProbePeriod = 10 * time.Second

// databaseProbeFailures is the number of the failed reads in a row that fail /readyz: a grace for a short failover.
const databaseProbeFailures = 3

// errNoRead is the error of the probe before its first read.
var errNoRead = errors.New("no read of the database succeeded yet")

// databaseProbe reads the current revision of the database in each period, and fails after failed reads in a row.
type databaseProbe struct {
	// store reads the current revision from the database.
	store storage.Interface
	// period is the time between two reads, and the timeout of a read.
	period time.Duration

	// mu guards failures and lastErr.
	mu sync.Mutex
	// failures is the number of the failed reads in a row, databaseProbeFailures before the first read.
	failures int
	// lastErr is the error of the last read, or nil after a read that succeeded.
	lastErr error
}

// newDatabaseProbe returns a probe of the store, which fails until its first read succeeds.
func newDatabaseProbe(store storage.Interface, period time.Duration) *databaseProbe {
	return &databaseProbe{
		store:    store,
		period:   period,
		failures: databaseProbeFailures,
		lastErr:  errNoRead,
	}
}

// run reads the current revision of the database in each period, until ctx ends.
func (p *databaseProbe) run(ctx context.Context) {
	wait.UntilWithContext(ctx, p.read, p.period)
}

// read reads the current revision of the database once, and keeps the result, unless ctx ended during the read.
func (p *databaseProbe) read(ctx context.Context) {
	readCtx, cancel := context.WithTimeout(ctx, p.period)
	defer cancel()

	_, err := p.store.GetCurrentResourceVersion(readCtx)

	if ctx.Err() != nil {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if err == nil {
		p.failures = 0
		p.lastErr = nil

		return
	}

	p.failures++
	p.lastErr = err

	logger := klog.FromContext(ctx)
	logger.Error(err, "Failed to read the revision of the database", "failuresInARow", p.failures)
}

// check returns the error of the last read after databaseProbeFailures failed reads in a row, or nil.
func (p *databaseProbe) check(*http.Request) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.failures < databaseProbeFailures {
		return nil
	}

	return fmt.Errorf("%d reads of the database failed in a row: %w", p.failures, p.lastErr)
}
