package postgresql

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/component-base/metrics"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// eventStream is the stream of the events of one watch: its LISTEN connection, and its place in the events.
type eventStream struct {
	// driver reads the events.
	driver *Driver

	// connection is the LISTEN connection of the watch.
	connection *listener

	// proof is the gauge of the time of the last proof that the stream was caught up.
	proof metrics.GaugeMetric

	// last is the revision of the last event of the stream.
	last int64

	// caughtUp tells that the last read had all the events: the next read waits for a notification first.
	caughtUp bool

	// idle is the timer of the wait for a notification: after keepalive, the stream pings its connection.
	idle *time.Timer

	// failedAt is the time of the first failure since the last read, or zero.
	failedAt time.Time

	// retryWait is the wait before the next try to listen again.
	retryWait time.Duration
}

// close stops the timer of the stream, and closes its connection.
func (s *eventStream) close() {
	s.idle.Stop()
	s.connection.close()
}

// next returns the events after the last event of the stream. When the stream caught up, it waits for a notification.
func (s *eventStream) next(ctx context.Context) ([]mvcc.Event, error) {
	if s.caughtUp {
		if err := s.wait(ctx); err != nil {
			return nil, fmt.Errorf("failed to wait for the next write: %w", err)
		}
	}

	events, err := s.driver.nextEvents(ctx, s.last)
	if err != nil {
		return nil, fmt.Errorf("failed to read the events after the revision %d: %w", s.last, err)
	}

	s.caughtUp = len(events) < eventPage
	s.failedAt = time.Time{}
	s.retryWait = firstRetryWait

	if s.caughtUp {
		s.proof.SetToCurrentTime()
	}

	if len(events) > 0 {
		s.last = events[len(events)-1].Revision
	}

	return events, nil
}

// afterFailure listens again after a failure, or returns the error that ends the watch, such as a missed event.
func (s *eventStream) afterFailure(ctx context.Context, failure error) error {
	switch {
	case ctx.Err() != nil:
		return failure
	case errors.Is(failure, sharederrors.ErrTooOld):
		mvcc.CountWatchEnd(s.driver.resource, sharedtypes.MetricsValueTooOld)

		return failure
	default:
		return s.listenAgain(ctx, failure)
	}
}

// listenAgain opens a new connection after the failure, with a longer wait at each try, for up to eventRetention.
func (s *eventStream) listenAgain(ctx context.Context, failure error) error {
	if s.failedAt.IsZero() {
		s.failedAt = time.Now()
	}

	s.connection.close()
	klog.V(2).InfoS("The watch listens again after a failure", "resource", s.driver.resource, "err", failure)

	for {
		if time.Since(s.failedAt) > eventRetention {
			mvcc.CountWatchEnd(s.driver.resource, endConnectionLost)

			return fmt.Errorf("failed to listen again within %s: %w", eventRetention, failure)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to listen again: %w", ctx.Err())
		case <-time.After(s.retryWait):
		}

		s.retryWait = min(2*s.retryWait, maxRetryWait)

		connection, err := s.driver.listen(ctx)
		if err == nil {
			s.connection = connection
			s.caughtUp = false

			return nil
		}

		failure = err
	}
}

// wait blocks until a notification of a newer revision, or the end of ctx or of the connection, and pings when idle.
func (s *eventStream) wait(ctx context.Context) error {
	if s.connection.notifiedAfter(s.last) {
		return nil
	}

	s.idle.Reset(s.driver.keepalive)

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("failed to wait for a notification: %w", ctx.Err())
		case <-s.connection.lost:
			return s.connection.lostError()
		case <-s.connection.notified:
			if s.connection.notifiedAfter(s.last) {
				return nil
			}

			continue
		case <-s.idle.C:
		}

		if err := s.connection.ping(s.driver.client.timeout); err != nil {
			return err
		}

		s.proof.SetToCurrentTime()
		s.idle.Reset(s.driver.keepalive)
	}
}
