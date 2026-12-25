package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/component-base/metrics"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The limits of a watch.
const (
	// eventPage is the most events of one read of a watch.
	eventPage = 100

	// notificationBuffer is the capacity of the channel of the notifications of a LISTEN connection.
	notificationBuffer = 32

	// keepaliveInterval is the time with no notification after which a watch pings its LISTEN connection.
	keepaliveInterval = 30 * time.Second
)

// The waits of a watch that listens again after a failure of its connection or of a read.
const (
	// firstRetryWait is the wait before the first try to listen again.
	firstRetryWait = 100 * time.Millisecond

	// maxRetryWait is the longest wait between two tries to listen again.
	maxRetryWait = 5 * time.Second
)

// listener is the LISTEN connection of one watch.
type listener struct {
	// conn is the LISTEN connection.
	conn *pq.ListenerConn

	// notified holds one signal when a notification came after the last wait.
	notified chan struct{}

	// notifiedRevision is the newest revision of the notifications.
	notifiedRevision atomic.Int64

	// unreadNotification tells that a notification came with no revision in its payload.
	unreadNotification atomic.Bool

	// lost closes when the connection ends.
	lost chan struct{}
}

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

// Watch implements mvcc.Driver: it listens, then it reads the events after its last revision after each notification.
func (d *Driver) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		connection, err := d.listen(ctx)
		if err != nil {
			if ctx.Err() == nil {
				mvcc.CountWatchEnd(d.resource, endOpenFailed)
				yield(mvcc.Event{}, fmt.Errorf("failed to listen for the writes: %w", err))
			}

			return
		}

		stream := &eventStream{
			driver:     d,
			connection: connection,
			proof:      mvcc.WatchProof(d.resource),
			last:       after,
			idle:       time.NewTimer(d.keepalive),
			retryWait:  firstRetryWait,
		}
		defer stream.close()

		for {
			events, err := stream.next(ctx)
			if err != nil {
				if endErr := stream.afterFailure(ctx, err); endErr != nil {
					if ctx.Err() == nil {
						yield(mvcc.Event{}, endErr)
					}

					return
				}

				continue
			}

			for _, event := range events {
				if !yield(event, nil) {
					return
				}
			}
		}
	}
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
	case errors.Is(failure, mvcc.ErrTooOld):
		mvcc.CountWatchEnd(s.driver.resource, endTooOld)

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

// nextEvents reads at most eventPage events after last in one snapshot, or mvcc.ErrTooOld for a missed event.
func (d *Driver) nextEvents(ctx context.Context, last int64) (events []mvcc.Event, err error) {
	ctx, span := tracing.Start(
		ctx,
		"postgresql.watch_read",
		resourceAttribute.String(d.resource),
		revisionAttribute.Int64(last),
	)
	defer tracing.End(span, &err)

	ctx, cancel := context.WithTimeout(ctx, d.client.timeout)
	defer cancel()

	rows, err := d.client.db.QueryContext(ctx, d.statements.ReadEvents, last, eventPage)
	if err != nil {
		return nil, fmt.Errorf("failed to read the events: %w", err)
	}
	defer rows.Close()

	var current int64

	for rows.Next() {
		var (
			revision       sql.NullInt64
			key            []byte
			deleted        sql.NullBool
			value          []byte
			createRevision sql.NullInt64
			prevRevision   sql.NullInt64
		)

		if err := rows.Scan(&current, &revision, &key, &deleted, &value, &createRevision, &prevRevision); err != nil {
			return nil, fmt.Errorf("failed to read an event: %w", err)
		}

		if !revision.Valid {
			break
		}

		event := mvcc.Event{
			Type:           eventType(deleted.Bool, prevRevision.Int64),
			Revision:       revision.Int64,
			Key:            string(key),
			Value:          nonNil(value),
			CreateRevision: createRevision.Int64,
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the events: %w", err)
	}

	missedLastEvents := len(events) == 0 && current > last
	missedFirstEvents := len(events) > 0 && events[0].Revision != last+1

	if missedLastEvents || missedFirstEvents {
		return nil, fmt.Errorf("%w: the table of the events has no revision %d", mvcc.ErrTooOld, last+1)
	}

	return events, nil
}

// eventType returns the type of the event of a write: a create has no previous revision, and a delete has no value.
func eventType(deleted bool, prevRevision int64) watch.EventType {
	switch {
	case prevRevision == 0:
		return watch.Added
	case deleted:
		return watch.Deleted
	default:
		return watch.Modified
	}
}

// listen opens a LISTEN connection, which connect_timeout limits, and listens on the channel of the resource.
func (d *Driver) listen(ctx context.Context) (*listener, error) {
	notifications := make(chan *pq.Notification, notificationBuffer)

	conn, err := pq.NewListenerConn(d.client.dataSource, notifications)
	if err != nil {
		return nil, fmt.Errorf("failed to open the LISTEN connection: %w", err)
	}

	connection := &listener{
		conn:     conn,
		notified: make(chan struct{}, 1),
		lost:     make(chan struct{}),
	}

	go connection.forward(notifications)

	stopOnCancel := context.AfterFunc(ctx, connection.closeConn)
	_, err = conn.Listen(d.channel)

	stopOnCancel()

	if err != nil {
		connection.close()

		return nil, fmt.Errorf("failed to listen on the channel %s: %w", d.channel, err)
	}

	return connection, nil
}

// forward keeps the newest revision of the notifications, signals each one in notified, and closes lost at the end.
func (l *listener) forward(notifications <-chan *pq.Notification) {
	for notification := range notifications {
		revision, err := strconv.ParseInt(notification.Extra, 10, 64)

		switch {
		case err != nil:
			l.unreadNotification.Store(true)
		case revision > l.notifiedRevision.Load():
			l.notifiedRevision.Store(revision)
		}

		select {
		case l.notified <- struct{}{}:
		default:
		}
	}

	close(l.lost)
}

// notifiedAfter reports whether a notification came for a revision after last, or with no revision since the last call.
func (l *listener) notifiedAfter(last int64) bool {
	return l.notifiedRevision.Load() > last || l.unreadNotification.Swap(false)
}

// lostError returns the error of the end of the connection. Call it only after lost closes.
func (l *listener) lostError() error {
	if err := l.conn.Err(); err != nil {
		return fmt.Errorf("the LISTEN connection ended: %w", err)
	}

	return errors.New("the LISTEN connection ended")
}

// ping sends an empty query on the connection, and closes the connection when no answer comes within timeout.
// NVSentinel: store-client/pkg/datastore/providers/postgresql/changestream.go: PostgreSQLChangeStreamWatcher.listenLoop
func (l *listener) ping(timeout time.Duration) error {
	deadline := time.AfterFunc(timeout, l.closeConn)
	defer deadline.Stop()

	if err := l.conn.Ping(); err != nil {
		return fmt.Errorf("failed to ping the LISTEN connection: %w", err)
	}

	return nil
}

// closeConn closes the connection, which ends its notifications.
func (l *listener) closeConn() {
	if err := l.conn.Close(); err != nil {
		klog.V(4).InfoS("Failed to close a LISTEN connection", "err", err)
	}
}

// close closes the connection, and waits for the end of forward.
func (l *listener) close() {
	l.closeConn()
	<-l.lost
}
