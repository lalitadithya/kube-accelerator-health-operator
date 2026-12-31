package postgresql

import (
	"context"
	"database/sql"
	"fmt"
	"iter"
	"time"

	"github.com/lib/pq"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Watch implements mvcc.Driver: it listens, then it reads the events after its last revision after each notification.
func (d *Driver) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		connection, err := d.listen(ctx)
		if err != nil {
			if ctx.Err() == nil {
				mvcc.CountWatchEnd(d.resource, sharedtypes.MetricsValueOpenFailed)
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

// nextEvents reads at most eventPage events after last in one snapshot, or ErrTooOld for a missed event.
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
			revision     sql.NullInt64
			key          []byte
			deleted      sql.NullBool
			value        []byte
			prevRevision sql.NullInt64
		)

		if err := rows.Scan(&current, &revision, &key, &deleted, &value, &prevRevision); err != nil {
			return nil, fmt.Errorf("failed to read an event: %w", err)
		}

		if !revision.Valid {
			break
		}

		event := mvcc.Event{
			Type:     eventType(deleted.Bool, prevRevision.Int64),
			Revision: revision.Int64,
			Key:      string(key),
			Value:    nonNil(value),
		}
		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the events: %w", err)
	}

	missedLastEvents := len(events) == 0 && current > last
	missedFirstEvents := len(events) > 0 && events[0].Revision != last+1

	if missedLastEvents || missedFirstEvents {
		return nil, fmt.Errorf("%w: the table of the events has no revision %d", sharederrors.ErrTooOld, last+1)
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
