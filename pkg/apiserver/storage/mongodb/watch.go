package mongodb

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// closeTimeout is the longest time of the close of a change stream.
const closeTimeout = 10 * time.Second

// The errors of a change stream that the driver finds itself. Each one ends the watch, and the watch cache lists again.
var (
	// errClosedCursor tells that the server closed the cursor of the change stream.
	errClosedCursor = errors.New("the server closed the cursor of the change stream")

	// errNewCursor tells that the client of MongoDB started the change stream again on a new cursor, for example after
	// a failover. The driver does not let it resume.
	errNewCursor = errors.New("the change stream started again on a new cursor")
)

// The types of the events of a change stream that the driver writes.
const (
	operationInsert  = "insert"
	operationReplace = "replace"
	operationDelete  = "delete"
)

// change is an event of the change stream of <resource>_objects.
type change struct {
	OperationType string         `bson:"operationType"`
	ClusterTime   bson.Timestamp `bson:"clusterTime"`

	DocumentKey struct {
		ID string `bson:"_id"`
	} `bson:"documentKey"`

	FullDocument *object `bson:"fullDocument"`
}

// Watch implements mvcc.Driver with a change stream on <resource>_objects. The stream starts at a known cluster time
// at or before the state of after: see clusterTimes. With no such time, the watch ends with an error that wraps
// mvcc.ErrTooOld.
//
// An insert is ADDED, a replace is MODIFIED, and the replace with a tombstone is DELETED. The revision of an event is
// the rev of its document. The driver keeps no resume token, so each error ends the watch. The driver uses TryNext, so
// the client timeout of each operation does not end a stream with no writes.
func (d *Driver) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		watchLags.start(d.resource)

		start, ok := d.times.at(after)
		if !ok {
			tooOld.WithLabelValues(d.resource, tooOldNoClusterTime).Inc()
			watchEnds.WithLabelValues(d.resource, endTooOld).Inc()
			yield(mvcc.Event{}, fmt.Errorf("%w: the storage knows no cluster time at or before the revision %d",
				mvcc.ErrTooOld, after))

			return
		}

		stream, err := d.objects.Watch(ctx, mongo.Pipeline{}, options.ChangeStream().SetStartAtOperationTime(&start))
		if err != nil {
			if ctx.Err() == nil {
				watchEnds.WithLabelValues(d.resource, endOpenFailed).Inc()
				yield(mvcc.Event{}, fmt.Errorf("failed to open the change stream: %w", err))
			}

			return
		}
		defer closeStream(ctx, stream)

		s := &changeStream{stream: stream, cursor: stream.ID(), after: after, resource: d.resource}

		for {
			e, at, err := s.next(ctx)

			switch {
			case ctx.Err() != nil:
				return
			case err != nil:
				watchEnds.WithLabelValues(d.resource, endReason(err)).Inc()
				yield(mvcc.Event{}, err)

				return
			}

			d.times.add(eventTimes, e.Revision, at)
			watchLags.prove(d.resource, time.Unix(int64(at.T), 0))

			if !yield(e, nil) {
				return
			}
		}
	}
}

// closeStream closes a change stream, also after the end of the context of its watch.
func closeStream(ctx context.Context, stream *mongo.ChangeStream) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
	defer cancel()

	if err := stream.Close(ctx); err != nil {
		klog.V(4).InfoS("Failed to close a change stream", "err", err)
	}
}

// changeStream is the change stream of one watch.
type changeStream struct {
	stream *mongo.ChangeStream

	// cursor is the ID of the first cursor of the stream.
	cursor int64

	// after is the revision of the start of the watch: the stream drops the writes up to it.
	after int64

	// tombstone is the ID of the document of the last tombstone, until the delete that follows it.
	tombstone string

	// resource is the resource of the stream, in the metric of its lag.
	resource string
}

// endReason returns the reason of the end of a change stream with err, for the metric watchEnds.
func endReason(err error) string {
	switch {
	case errors.Is(err, errClosedCursor):
		return endClosedCursor
	case errors.Is(err, errNewCursor):
		return endNewCursor
	default:
		return endStreamError
	}
}

// next returns the next event after the revision after, and the cluster time of its write.
func (s *changeStream) next(ctx context.Context) (mvcc.Event, bson.Timestamp, error) {
	for {
		if !s.stream.TryNext(ctx) {
			if err := s.ended(ctx); err != nil {
				return mvcc.Event{}, bson.Timestamp{}, err
			}

			// No write came before the await time of the server: the stream is caught up.
			watchLags.prove(s.resource, time.Now())

			continue
		}

		if id := s.stream.ID(); id != 0 && id != s.cursor {
			return mvcc.Event{}, bson.Timestamp{}, errNewCursor
		}

		var c change
		if err := s.stream.Decode(&c); err != nil {
			return mvcc.Event{}, bson.Timestamp{}, fmt.Errorf("failed to decode an event of the change stream: %w", err)
		}

		e, skip, err := s.event(&c)
		if err != nil || !skip {
			return e, c.ClusterTime, err
		}
	}
}

// ended returns the error of a TryNext that found no event, or nil when the stream goes on.
func (s *changeStream) ended(ctx context.Context) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case s.stream.Err() != nil:
		return fmt.Errorf("the change stream failed: %w", s.stream.Err())
	case s.stream.ID() == 0:
		return errClosedCursor
	case s.stream.ID() != s.cursor:
		return errNewCursor
	default:
		return nil
	}
}

// event returns the event of a change. It reports skip for a write up to the revision after, and for the delete that
// follows a tombstone. Any other change ends the watch. Examples are a delete with no tombstone, an update that is not
// a replace, the drop of the collection, and an invalidate.
func (s *changeStream) event(c *change) (mvcc.Event, bool, error) {
	switch c.OperationType {
	case operationInsert, operationReplace:
		return s.write(c)
	case operationDelete:
		if s.tombstone == "" || c.DocumentKey.ID != s.tombstone {
			return mvcc.Event{}, false, fmt.Errorf("the change stream has a delete of the document %q with no "+
				"tombstone", c.DocumentKey.ID)
		}

		s.tombstone = ""

		return mvcc.Event{}, true, nil
	default:
		return mvcc.Event{}, false, fmt.Errorf("the change stream has an event %s", c.OperationType)
	}
}

// write returns the event of an insert or a replace. An insert is ADDED, a replace is MODIFIED, and the replace with a
// tombstone is DELETED. It reports skip for a write up to the revision after.
func (s *changeStream) write(c *change) (mvcc.Event, bool, error) {
	doc := c.FullDocument
	if doc == nil {
		return mvcc.Event{}, false, fmt.Errorf("the change stream has an event %s with no document", c.OperationType)
	}

	key, err := decodeKey(doc.Key)
	if err != nil {
		return mvcc.Event{}, false, err
	}

	eventType := watch.Added

	switch {
	case c.OperationType == operationReplace && doc.Deleted:
		eventType, s.tombstone = watch.Deleted, doc.Key
	case c.OperationType == operationReplace:
		eventType = watch.Modified
	}

	if doc.Rev <= s.after {
		return mvcc.Event{}, true, nil
	}

	return mvcc.Event{Type: eventType, Revision: doc.Rev, Key: key, Value: nonNil(doc.Value),
		CreateRevision: doc.CreateRev}, false, nil
}

// The sources of the cluster times of a driver.
const (
	writeTimes = iota
	listTimes
	eventTimes

	timeSources
)

// keptTimes is the number of the cluster times that a driver keeps for each source.
const keptTimes = 64

// clusterTimes keeps in memory the cluster times of the last keptTimes revisions of each source. The time of a list or
// of an event is the state at its revision. The time of a write is the operation time of its increment: after the
// snapshot of its transaction, and before the commit of the write.
//
// The rule for a watch from R is to start at the newest known time at or before the state of R. The stream drops the
// writes up to R, so it misses no write. For one revision, the time of an event wins, then the time of a list.
type clusterTimes struct {
	mu      sync.Mutex
	sources [timeSources][keptTimes]revisionTime
	next    [timeSources]int
}

// revisionTime is a revision and a cluster time of it.
type revisionTime struct {
	revision int64
	time     bson.Timestamp
}

// add records the cluster time of a revision from a source.
func (c *clusterTimes) add(source int, revision int64, at bson.Timestamp) {
	if at.IsZero() {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.sources[source][c.next[source]] = revisionTime{revision: revision, time: at}
	c.next[source] = (c.next[source] + 1) % keptTimes
}

// at returns the time for the start of a watch from revision, and reports whether the driver knows one. A revision of
// 0 is an empty place. The sources go in the order of the rule: a later source wins a tie.
func (c *clusterTimes) at(revision int64) (bson.Timestamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var newest revisionTime

	for i := range c.sources {
		for _, known := range c.sources[i] {
			if known.revision > 0 && known.revision <= revision && known.revision >= newest.revision {
				newest = known
			}
		}
	}

	return newest.time, newest.revision > 0
}

// exact returns the time of the state of exactly revision: the time of an event or of a list of it.
func (c *clusterTimes) exact(revision int64) (bson.Timestamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, source := range []int{eventTimes, listTimes} {
		for _, known := range c.sources[source] {
			if known.revision == revision {
				return known.time, true
			}
		}
	}

	return bson.Timestamp{}, false
}
