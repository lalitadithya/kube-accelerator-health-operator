package mongodb

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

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
				mvcc.CountWatchEnd(d.resource, sharedtypes.MetricsValueOpenFailed)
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

// startTime returns the newest time at or before the commit of after, from the memory or the slots, or ErrTooOld.
func (d *Driver) startTime(ctx context.Context, after int64) (bson.Timestamp, error) {
	if start, ok := d.times.at(after); ok {
		return start, nil
	}

	start, ok, err := d.sharedTimeAt(ctx, after)
	if err != nil {
		if ctx.Err() == nil {
			mvcc.CountWatchEnd(d.resource, sharedtypes.MetricsValueOpenFailed)
		}

		return bson.Timestamp{}, fmt.Errorf("failed to read the slots: %w", err)
	}

	if !ok {
		tooOld.WithLabelValues(d.resource, tooOldNoClusterTime).Inc()
		mvcc.CountWatchEnd(d.resource, sharedtypes.MetricsValueTooOld)

		return bson.Timestamp{}, fmt.Errorf(
			"%w: the storage knows no cluster time at or before the revision %d",
			sharederrors.ErrTooOld,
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

// endReason returns the reason of the end of a change stream with err, for the metric of the watch ends.
func endReason(err error) string {
	switch {
	case errors.Is(err, sharederrors.ErrClosedCursor):
		return endClosedCursor
	case errors.Is(err, sharederrors.ErrNewCursor):
		return endNewCursor
	default:
		return endStreamError
	}
}
