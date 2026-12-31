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
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Range implements mvcc.Driver in one snapshot, and records the time of the snapshot for the revision of the read.
func (d *Driver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	if d.history != nil {
		return d.historyRange(ctx, request)
	}

	var recorded *bson.Timestamp

	if request.Revision != 0 {
		if at, ok := d.times.exact(request.Revision); ok {
			recorded = &at
		}
	}

	response, shared, at, err := d.rangeAt(ctx, request, recorded)
	if err != nil && recorded != nil && isSnapshotTooOld(err) {
		response, shared, at, err = d.rangeAt(ctx, request, nil)
	}

	if err == nil && shared != nil {
		response, _, at, err = d.rangeAt(ctx, request, shared)
	}

	if err != nil {
		d.countTooOld(err)

		return nil, fmt.Errorf("failed to read the range: %w", snapshotTooOld(err))
	}

	d.times.add(listTimes, response.Revision, at)
	mvcc.RecordRevision(d.resource, response.Revision)

	return response, nil
}

// historyRange reads a range of the history in the newest snapshot: at an older revision, its kept entries up to it.
func (d *Driver) historyRange(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	var (
		response *mvcc.RangeResponse
		current  int64
	)

	at, err := d.snapshot(ctx, nil, func(ctx context.Context) error {
		var err error
		if current, err = readCounter(ctx, d.meta); err != nil {
			return fmt.Errorf("failed to read the current revision: %w", err)
		}

		revision, err := mvcc.ReadRevision(request.Revision, current, true)
		if err != nil {
			return fmt.Errorf("failed to check the revision %d: %w", request.Revision, err)
		}

		filter := bson.D{
			{Key: sharedtypes.MongoDBIDField, Value: idRange(request)},
			{Key: fieldRev, Value: bson.D{{Key: "$lte", Value: revision}}},
		}

		entries, err := d.find(ctx, filter, pageLimit(request.Limit), allFields)
		if err != nil {
			return fmt.Errorf("failed to find the entries: %w", err)
		}

		var count int64
		if request.Count {
			if count, err = d.objects.CountDocuments(ctx, filter); err != nil {
				return fmt.Errorf("failed to count the entries: %w", err)
			}
		}

		response = mvcc.NewRangeResponse(request, entries, revision, count)

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to read the range of the history: %w", err)
	}

	if response.Revision == current {
		d.times.add(listTimes, current, at)
	}

	mvcc.RecordRevision(d.resource, current)

	return response, nil
}

// rangeAt reads a range in the snapshot at recorded, or the newest, or returns the slot time of an older revision.
func (d *Driver) rangeAt(
	ctx context.Context,
	request mvcc.RangeRequest,
	recorded *bson.Timestamp,
) (*mvcc.RangeResponse, *bson.Timestamp, bson.Timestamp, error) {
	var (
		response *mvcc.RangeResponse
		shared   *bson.Timestamp
	)

	at, err := d.snapshot(ctx, recorded, func(ctx context.Context) error {
		var err error

		response, shared, err = d.readRange(ctx, request, recorded != nil)

		return err
	})
	if err != nil {
		return nil, nil, bson.Timestamp{}, fmt.Errorf("failed to read the snapshot: %w", err)
	}

	return response, shared, at, nil
}

// readRange reads the counter and the entries of a range in the snapshot of ctx, or returns a slot time.
func (d *Driver) readRange(
	ctx context.Context,
	request mvcc.RangeRequest,
	recorded bool,
) (*mvcc.RangeResponse, *bson.Timestamp, error) {
	current, err := readCounter(ctx, d.meta)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read the current revision: %w", err)
	}

	revision, shared, err := d.readRevision(ctx, request.Revision, current, recorded)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the revision of the read: %w", err)
	}

	if shared != nil {
		return nil, shared, nil
	}

	filter := bson.D{{Key: sharedtypes.MongoDBIDField, Value: idRange(request)}}

	entries, err := d.find(ctx, filter, pageLimit(request.Limit), allFields)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find the entries: %w", err)
	}

	var count int64
	if request.Count {
		if count, err = d.objects.CountDocuments(ctx, filter); err != nil {
			return nil, nil, fmt.Errorf("failed to count the entries: %w", err)
		}
	}

	return mvcc.NewRangeResponse(request, entries, revision, count), nil, nil
}

// pageLimit returns the limit of the read of a page: one entry more than limit tells whether the range has more keys.
func pageLimit(limit int64) int64 {
	if limit > 0 {
		return limit + 1
	}

	return 0
}

// readRevision returns the revision of a read in the snapshot of ctx, or the slot time of an older revision.
func (d *Driver) readRevision(
	ctx context.Context,
	requested int64,
	current int64,
	recorded bool,
) (int64, *bson.Timestamp, error) {
	if recorded && current != requested {
		return 0, nil, fmt.Errorf(
			"%w: the group of the revision %d ends at the revision %d",
			errInsideGroup,
			requested,
			current,
		)
	}

	if !recorded && requested != 0 && requested < current {
		at, ok, err := d.sharedTimeOf(ctx, requested)

		switch {
		case err != nil:
			return 0, nil, fmt.Errorf("failed to read the slot of an older revision: %w", err)
		case ok:
			return 0, &at, nil
		}
	}

	revision, err := mvcc.ReadRevision(requested, current, false)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to check the revision %d: %w", requested, err)
	}

	return revision, nil, nil
}

// errInsideGroup tells that a read is at a revision inside a group: no snapshot holds the state of such a revision.
var errInsideGroup = fmt.Errorf("%w: no snapshot holds a revision inside a group", sharederrors.ErrTooOld)

// countTooOld counts a read that is too old, by reason: the snapshot window, a revision in a group, or no slot.
func (d *Driver) countTooOld(err error) {
	switch {
	case isSnapshotTooOld(err):
		tooOld.WithLabelValues(d.resource, tooOldSnapshotWindow).Inc()
	case errors.Is(err, errInsideGroup):
		tooOld.WithLabelValues(d.resource, tooOldInsideGroup).Inc()
	case errors.Is(err, sharederrors.ErrTooOld):
		tooOld.WithLabelValues(d.resource, tooOldNoSlot).Inc()
	}
}

// isSnapshotTooOld reports whether err is SnapshotTooOld of MongoDB: a read at a time before the snapshot window.
func isSnapshotTooOld(err error) bool {
	var serverErr mongo.ServerError

	return errors.As(err, &serverErr) && serverErr.HasErrorCode(codeSnapshotTooOld)
}

// snapshotTooOld wraps ErrTooOld around the error SnapshotTooOld of MongoDB. It returns each other error as it is.
func snapshotTooOld(err error) error {
	if isSnapshotTooOld(err) {
		return fmt.Errorf("%w: %w", sharederrors.ErrTooOld, err)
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

// find returns the entries that filter selects with the fields of projection, in key order: at most limit, all for 0.
func (d *Driver) find(ctx context.Context, filter bson.D, limit int64, projection bson.D) ([]mvcc.Entry, error) {
	findOptions := options.Find().SetSort(bson.D{{Key: sharedtypes.MongoDBIDField, Value: 1}})
	if projection != nil {
		findOptions.SetProjection(projection)
	}

	if limit > 0 {
		findOptions.SetLimit(limit).SetBatchSize(batchSize(limit))
	}

	cursor, err := d.objects.Find(ctx, filter, findOptions)
	if err != nil {
		return nil, fmt.Errorf("failed to find the documents: %w", err)
	}

	var objects []object
	if err := cursor.All(ctx, &objects); err != nil {
		return nil, fmt.Errorf("failed to decode the documents: %w", err)
	}

	entries := make([]mvcc.Entry, 0, len(objects))

	for _, stored := range objects {
		entry, err := stored.entry()
		if err != nil {
			return nil, fmt.Errorf("failed to read a document of the range: %w", err)
		}

		entries = append(entries, *entry)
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
