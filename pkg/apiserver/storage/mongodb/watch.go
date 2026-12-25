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
	"k8s.io/component-base/metrics"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// closeTimeout is the longest time of the close of a change stream.
const closeTimeout = 10 * time.Second

// The errors of a change stream that the driver finds itself. Each one ends the watch, and the watch cache lists again.
var (
	// errClosedCursor tells that the server closed the cursor of the change stream.
	// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: errChangeStreamClosed
	errClosedCursor = errors.New("the server closed the cursor of the change stream")

	// errNewCursor tells that the change stream started again on a new cursor, as after a failover, with a gap.
	errNewCursor = errors.New("the change stream started again on a new cursor with no next revision")
)

// The types of the events of a change stream that the driver writes.
const (
	// operationInsert is the event of a create.
	operationInsert = "insert"

	// operationReplace is the event of an update, or of a tombstone.
	operationReplace = "replace"

	// operationDelete is the event of the delete that follows a tombstone.
	operationDelete = "delete"
)

// change is an event of the change stream of <resource>_objects.
type change struct {
	// OperationType is the type of the event.
	OperationType string `bson:"operationType"`

	// ClusterTime is the cluster time of the write.
	ClusterTime bson.Timestamp `bson:"clusterTime"`

	// DocumentKey holds the ID of the document.
	DocumentKey struct {
		// ID is the ID of the document.
		ID string `bson:"_id"`
	} `bson:"documentKey"`

	// FullDocument is the document after an insert or a replace.
	FullDocument *object `bson:"fullDocument"`
}

// Watch implements mvcc.Driver with a change stream on <resource>_objects, from a known cluster time.
func (d *Driver) Watch(ctx context.Context, after int64) iter.Seq2[mvcc.Event, error] {
	return func(yield func(mvcc.Event, error) bool) {
		proof := mvcc.WatchProof(d.resource)

		start, err := d.startTime(ctx, after)
		if err != nil {
			if ctx.Err() == nil {
				yield(mvcc.Event{}, fmt.Errorf("failed to find the start of the change stream: %w", err))
			}

			return
		}

		pipeline := mongo.Pipeline{}
		if d.history != nil {
			pipeline = mongo.Pipeline{noExpiries}
		}

		stream, err := d.objects.Watch(ctx, pipeline, options.ChangeStream().SetStartAtOperationTime(&start))
		if err != nil {
			if ctx.Err() == nil {
				mvcc.CountWatchEnd(d.resource, endOpenFailed)
				yield(mvcc.Event{}, fmt.Errorf("failed to open the change stream: %w", err))
			}

			return
		}
		defer closeStream(ctx, stream)

		changes := &changeStream{
			stream: stream,
			cursor: stream.ID(),
			after:  after,
			last:   after,
			proof:  proof,
		}

		for {
			event, at, err := changes.next(ctx)

			switch {
			case ctx.Err() != nil:
				return
			case err != nil:
				mvcc.CountWatchEnd(d.resource, endReason(err))
				yield(mvcc.Event{}, fmt.Errorf("failed to read the next event: %w", err))

				return
			}

			d.times.add(eventTimes, event.Revision, at)
			proof.Set(float64(at.T))

			if !yield(event, nil) {
				return
			}
		}
	}
}

// startTime returns the newest time at or before the commit of after, from the memory or the slots, or mvcc.ErrTooOld.
func (d *Driver) startTime(ctx context.Context, after int64) (bson.Timestamp, error) {
	if start, ok := d.times.at(after); ok {
		return start, nil
	}

	start, ok, err := d.sharedTimeAt(ctx, after)
	if err != nil {
		if ctx.Err() == nil {
			mvcc.CountWatchEnd(d.resource, endOpenFailed)
		}

		return bson.Timestamp{}, fmt.Errorf("failed to read the slots of the counter: %w", err)
	}

	if !ok {
		tooOld.WithLabelValues(d.resource, tooOldNoClusterTime).Inc()
		mvcc.CountWatchEnd(d.resource, endTooOld)

		return bson.Timestamp{}, fmt.Errorf(
			"%w: the storage knows no cluster time at or before the revision %d",
			mvcc.ErrTooOld,
			after,
		)
	}

	return start, nil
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
	// stream is the change stream of MongoDB.
	stream *mongo.ChangeStream

	// cursor is the ID of the first cursor of the stream.
	cursor int64

	// after is the revision of the start of the watch: the stream drops the writes up to it.
	after int64

	// last is the revision of the last event that the stream sent, or after.
	last int64

	// tombstone is the ID of the document of the last tombstone, until the delete that follows it.
	tombstone string

	// proof is the gauge of the time of the last proof that the stream was caught up.
	proof metrics.GaugeMetric
}

// endReason returns the reason of the end of a change stream with err, for the metric of the watch ends.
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
				return mvcc.Event{}, bson.Timestamp{}, fmt.Errorf("failed to wait for a change: %w", err)
			}

			s.proof.SetToCurrentTime()

			continue
		}

		var decoded change
		if err := s.stream.Decode(&decoded); err != nil {
			return mvcc.Event{}, bson.Timestamp{}, fmt.Errorf("failed to decode an event of the change stream: %w", err)
		}

		if id := s.stream.ID(); id != 0 && id != s.cursor {
			if !s.continues(&decoded) {
				return mvcc.Event{}, bson.Timestamp{}, errNewCursor
			}

			s.cursor = id
		}

		event, skip, err := s.event(&decoded)
		if err != nil {
			return mvcc.Event{}, bson.Timestamp{}, fmt.Errorf("failed to read the event of a change: %w", err)
		}

		if !skip {
			s.last = event.Revision

			return event, decoded.ClusterTime, nil
		}
	}
}

// ended returns the error of a TryNext that found no event, or nil when the stream goes on.
// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: classifyStreamStep
func (s *changeStream) ended(ctx context.Context) error {
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("failed to wait for the change stream: %w", ctx.Err())
	case s.stream.Err() != nil:
		return fmt.Errorf("failed to read the change stream: %w", s.stream.Err())
	case s.stream.ID() == 0:
		return errClosedCursor
	default:
		return nil
	}
}

// continues reports whether the first event of a new cursor follows the last event of the stream, with no gap.
func (s *changeStream) continues(changeEvent *change) bool {
	switch changeEvent.OperationType {
	case operationInsert, operationReplace:
		doc := changeEvent.FullDocument

		return doc != nil && (doc.Rev == s.last+1 || doc.Rev <= s.after)
	case operationDelete:
		return changeEvent.DocumentKey.ID == s.tombstone
	default:
		return false
	}
}

// event returns the event of a change, or skip for a write up to after or the delete of a tombstone, else an error.
func (s *changeStream) event(changeEvent *change) (mvcc.Event, bool, error) {
	switch changeEvent.OperationType {
	case operationInsert, operationReplace:
		event, skip, err := s.write(changeEvent)
		if err != nil {
			return mvcc.Event{}, false, fmt.Errorf("failed to read the write of a document: %w", err)
		}

		return event, skip, nil
	case operationDelete:
		documentID := changeEvent.DocumentKey.ID
		if s.tombstone == "" || documentID != s.tombstone {
			return mvcc.Event{}, false, fmt.Errorf(
				"the change stream has a delete of the document %q with no tombstone",
				documentID,
			)
		}

		s.tombstone = ""

		return mvcc.Event{}, true, nil
	default:
		return mvcc.Event{}, false, fmt.Errorf("the change stream has an event %s", changeEvent.OperationType)
	}
}

// write returns the event of an insert or a replace, and reports skip for a write up to the revision after.
func (s *changeStream) write(changeEvent *change) (mvcc.Event, bool, error) {
	doc := changeEvent.FullDocument
	if doc == nil {
		return mvcc.Event{}, false, fmt.Errorf(
			"the change stream has an event %s with no document",
			changeEvent.OperationType,
		)
	}

	key, err := decodeKey(doc.Key)
	if err != nil {
		return mvcc.Event{}, false, fmt.Errorf("failed to read the key of the document: %w", err)
	}

	eventType := watch.Added

	switch {
	case changeEvent.OperationType == operationReplace && doc.Deleted:
		eventType = watch.Deleted
		s.tombstone = doc.Key
	case changeEvent.OperationType == operationReplace:
		eventType = watch.Modified
	}

	if doc.Rev <= s.after {
		return mvcc.Event{}, true, nil
	}

	event := mvcc.Event{
		Type:           eventType,
		Revision:       doc.Rev,
		Key:            key,
		Value:          nonNil(doc.Value),
		CreateRevision: doc.CreateRev,
	}

	return event, false, nil
}

// The sources of the cluster times of a driver, in the order in which a later source wins a tie.
const (
	// writeTimes are the operation times of the increments of the groups: before the commits of their revisions.
	writeTimes = iota

	// listTimes are the times of the snapshots of the lists: the states of their revisions.
	listTimes

	// eventTimes are the cluster times of the events: the commits of their groups, at the state of the last revision.
	eventTimes

	// timeSources is the number of the sources.
	timeSources
)

// keptTimes is the number of the cluster times that a driver keeps for each source.
const keptTimes = 64

// clusterTimes keeps in memory the cluster times of the last keptTimes revisions of each source.
type clusterTimes struct {
	// mu guards sources and next.
	mu sync.Mutex

	// sources holds a ring of revisions and their times for each source.
	sources [timeSources][keptTimes]revisionTime

	// next is the next place in the ring of each source.
	next [timeSources]int
}

// revisionTime is a revision and a cluster time of it.
type revisionTime struct {
	// revision is the revision, or 0 for an empty place.
	revision int64

	// time is a cluster time of the revision.
	time bson.Timestamp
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

// at returns the newest known time at or before the commit of revision: a change stream from it has each later event.
func (c *clusterTimes) at(revision int64) (bson.Timestamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var newest revisionTime

	for i := range c.sources {
		for _, known := range c.sources[i] {
			atOrBefore := known.revision > 0 && known.revision <= revision
			notOlder := known.revision >= newest.revision

			if atOrBefore && notOlder {
				newest = known
			}
		}
	}

	return newest.time, newest.revision > 0
}

// exact returns the time of an event or a list of revision: the state of exactly revision, or of the end of its group.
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
