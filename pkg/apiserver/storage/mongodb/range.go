package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// Range implements mvcc.Driver. One snapshot reads the counter and the entries of <resource>_objects. The driver keeps
// no older state. It reads an older revision only at the cluster time of a list or an event of that revision, which
// it recorded. Thus the later pages of one list read the snapshot of its first page. Else an older revision is
// ErrTooOld, also when MongoDB no longer keeps that snapshot.
//
// The driver records the time of the snapshot for the revision of the read. The watch cache lists, then watches
// from the revision of the list.
func (d *Driver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	var (
		response *mvcc.RangeResponse
		recorded *bson.Timestamp
	)

	if request.Revision != 0 {
		if at, ok := d.times.exact(request.Revision); ok {
			recorded = &at
		}
	}

	at, err := d.snapshot(ctx, recorded, func(ctx context.Context) error {
		var err error

		response, err = d.readRange(ctx, request, recorded != nil)

		return err
	})
	if err != nil {
		return nil, snapshotTooOld(err)
	}

	d.times.add(listTimes, response.Revision, at)

	return response, nil
}

// readRange reads the counter and the entries of a range in the snapshot of ctx. At a recorded time, the counter must
// be the revision of the request.
func (d *Driver) readRange(ctx context.Context, request mvcc.RangeRequest, recorded bool) (*mvcc.RangeResponse,
	error) {
	current, err := readCounter(ctx, d.meta)
	if err != nil {
		return nil, err
	}

	if recorded && current != request.Revision {
		return nil, fmt.Errorf("%w: the counter at the time of the revision %d is %d", mvcc.ErrTooOld,
			request.Revision, current)
	}

	revision, err := mvcc.ReadRevision(request.Revision, current, current)
	if err != nil {
		return nil, err
	}

	filter := bson.D{{Key: fieldID, Value: idRange(request)}}

	// One more entry than the limit tells whether the range has more keys.
	var limit int64
	if request.Limit > 0 {
		limit = request.Limit + 1
	}

	entries, err := d.find(ctx, filter, limit)
	if err != nil {
		return nil, err
	}

	var count int64
	if request.Count {
		if count, err = d.objects.CountDocuments(ctx, filter); err != nil {
			return nil, err
		}
	}

	return mvcc.NewRangeResponse(request, entries, revision, count), nil
}

// snapshotTooOld wraps mvcc.ErrTooOld around the error SnapshotTooOld of MongoDB. It returns each other error as it is.
func snapshotTooOld(err error) error {
	var serverErr mongo.ServerError
	if errors.As(err, &serverErr) && serverErr.HasErrorCode(codeSnapshotTooOld) {
		return fmt.Errorf("%w: %w", mvcc.ErrTooOld, err)
	}

	return err
}

// idRange returns the condition of the range of a request on the IDs of the keys.
func idRange(request mvcc.RangeRequest) bson.D {
	condition := bson.D{{Key: "$gte", Value: encodeKey(request.Start)}}
	if request.End != "" {
		condition = append(condition, bson.E{Key: "$lt", Value: encodeKey(request.End)})
	}

	return condition
}

// find returns the entries of <resource>_objects that the filter selects, in key order, at most limit, or all for 0.
func (d *Driver) find(ctx context.Context, filter bson.D, limit int64) ([]mvcc.Entry, error) {
	opts := options.Find().SetSort(bson.D{{Key: fieldID, Value: 1}})
	if limit > 0 {
		opts.SetLimit(limit).SetBatchSize(batchSize(limit))
	}

	cursor, err := d.objects.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}

	var objects []object
	if err := cursor.All(ctx, &objects); err != nil {
		return nil, err
	}

	entries := make([]mvcc.Entry, 0, len(objects))

	for i := range objects {
		e, err := objects[i].entry()
		if err != nil {
			return nil, err
		}

		entries = append(entries, *e)
	}

	return entries, nil
}

// batchSize returns the size of the first batch of a read of limit documents, so that the read needs one round trip.
func batchSize(limit int64) int32 {
	if limit > math.MaxInt32 {
		return math.MaxInt32
	}

	return int32(max(limit, 0))
}
