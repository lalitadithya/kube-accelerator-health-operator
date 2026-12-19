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
// no older state. It reads an older revision only at a cluster time of the state of that revision:
//
//   - the time of a list or an event of the revision, which the process recorded. Thus the later pages of one list
//     read the snapshot of its first page;
//   - else the time in the document of the counter, which the next write recorded: see sharedTimes. Thus another
//     replica continues the list.
//
// Else an older revision is ErrTooOld, also when MongoDB no longer keeps that snapshot. The driver records the time of
// the snapshot for the revision of the read. The watch cache lists, then watches from the revision of the list.
//
// A recorded time can be older than the snapshot window of MongoDB (minSnapshotHistoryWindowInSeconds), for example
// after a time with no writes. MongoDB then refuses the read with SnapshotTooOld. Range then reads as with no recorded
// time: the newest snapshot has the revision when it is current, and else the time in the document of the counter
// can have it.
func (d *Driver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	var recorded *bson.Timestamp

	if request.Revision != 0 {
		if at, ok := d.times.exact(request.Revision); ok {
			recorded = &at
		}
	}

	response, shared, at, err := d.rangeAt(ctx, request, recorded)
	if recorded != nil && isSnapshotTooOld(err) {
		response, shared, at, err = d.rangeAt(ctx, request, nil)
	}

	if err == nil && shared != nil {
		response, _, at, err = d.rangeAt(ctx, request, shared)
	}

	if err != nil {
		d.countTooOld(err)

		return nil, snapshotTooOld(err)
	}

	d.times.add(listTimes, response.Revision, at)
	revision.WithLabelValues(d.resource).Set(float64(response.Revision))

	return response, nil
}

// rangeAt reads a range in one snapshot: at the time recorded, or in the newest snapshot for nil. It returns the
// response and the time of the snapshot. An older revision with no recorded time can have a time in the document of
// the counter. Then rangeAt returns no response, but that time.
func (d *Driver) rangeAt(ctx context.Context, request mvcc.RangeRequest, recorded *bson.Timestamp) (
	*mvcc.RangeResponse, *bson.Timestamp, bson.Timestamp, error) {
	var (
		response *mvcc.RangeResponse
		shared   *bson.Timestamp
	)

	at, err := d.snapshot(ctx, recorded, func(ctx context.Context) error {
		var err error

		response, shared, err = d.readRange(ctx, request, recorded != nil)

		return err
	})

	return response, shared, at, err
}

// readRange reads the counter and the entries of a range in the snapshot of ctx. At a recorded time, the counter must
// be the revision of the request. With no recorded time, an older revision needs its time in the document of the
// counter: readRange then returns that time, and reads no entry.
func (d *Driver) readRange(ctx context.Context, request mvcc.RangeRequest, recorded bool) (*mvcc.RangeResponse,
	*bson.Timestamp, error) {
	current, err := readCounter(ctx, d.meta)
	if err != nil {
		return nil, nil, err
	}

	revision, shared, err := d.readRevision(ctx, request.Revision, current, recorded)
	if err != nil || shared != nil {
		return nil, shared, err
	}

	filter := bson.D{{Key: fieldID, Value: idRange(request)}}

	// One more entry than the limit tells whether the range has more keys.
	var limit int64
	if request.Limit > 0 {
		limit = request.Limit + 1
	}

	entries, err := d.find(ctx, filter, limit)
	if err != nil {
		return nil, nil, err
	}

	var count int64
	if request.Count {
		if count, err = d.objects.CountDocuments(ctx, filter); err != nil {
			return nil, nil, err
		}
	}

	return mvcc.NewRangeResponse(request, entries, revision, count), nil, nil
}

// readRevision returns the revision of a read of requested in the snapshot of ctx, where the counter is current. At
// a recorded time, the counter must be requested. With no recorded time, an older revision needs its time in the
// document of the counter: readRevision then returns that time.
func (d *Driver) readRevision(ctx context.Context, requested, current int64, recorded bool) (int64, *bson.Timestamp,
	error) {
	if recorded && current != requested {
		return 0, nil, fmt.Errorf("%w: the counter at the time of the revision %d is %d", mvcc.ErrTooOld,
			requested, current)
	}

	if !recorded && requested != 0 && requested < current {
		at, ok, err := d.sharedTimeOf(ctx, requested)

		switch {
		case err != nil:
			return 0, nil, err
		case ok:
			return 0, &at, nil
		}
	}

	revision, err := mvcc.ReadRevision(requested, current, current)

	return revision, nil, err
}

// countTooOld counts a read that is too old, by reason: the snapshot window of MongoDB, or no slot of the revision.
func (d *Driver) countTooOld(err error) {
	switch {
	case isSnapshotTooOld(err):
		tooOld.WithLabelValues(d.resource, tooOldSnapshotWindow).Inc()
	case errors.Is(err, mvcc.ErrTooOld):
		tooOld.WithLabelValues(d.resource, tooOldNoSlot).Inc()
	}
}

// isSnapshotTooOld reports whether err is the error SnapshotTooOld of MongoDB: a read at a cluster time that is older
// than the snapshot window.
func isSnapshotTooOld(err error) bool {
	var serverErr mongo.ServerError

	return errors.As(err, &serverErr) && serverErr.HasErrorCode(codeSnapshotTooOld)
}

// snapshotTooOld wraps mvcc.ErrTooOld around the error SnapshotTooOld of MongoDB. It returns each other error as it is.
func snapshotTooOld(err error) error {
	if isSnapshotTooOld(err) {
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
