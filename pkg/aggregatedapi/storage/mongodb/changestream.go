package mongodb

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/component-base/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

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
				return mvcc.Event{}, bson.Timestamp{}, sharederrors.ErrNewCursor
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
		return sharederrors.ErrClosedCursor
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
		Type:     eventType,
		Revision: doc.Rev,
		Key:      key,
		Value:    nonNil(doc.Value),
	}

	return event, false, nil
}
