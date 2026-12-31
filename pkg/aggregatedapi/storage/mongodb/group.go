package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// transactionOptions are the options of the transaction of a group: snapshot reads, majority writes, on the primary.
var transactionOptions = options.Transaction().
	SetReadConcern(readconcern.Snapshot()).
	SetWriteConcern(writeconcern.Majority()).
	SetReadPreference(readpref.Primary())

// Write implements mvcc.Driver: the committer writes it in a group, whose transaction reads the entry that it replaces.
func (d *Driver) Write(ctx context.Context, key string, value []byte, expected int64) (int64, error) {
	return d.committer.Write(ctx, key, value, expected)
}

// WriteGroup implements groupcommit.Writer: one transaction under the lock up to its majority commit, then the slots.
func (d *Driver) WriteGroup(ctx context.Context, group *groupcommit.Group) (int64, error) {
	session, err := d.client.StartSession()
	if err != nil {
		return 0, fmt.Errorf("failed to start the session of the group: %w", err)
	}
	defer session.EndSession(context.WithoutCancel(ctx))

	var hold *grouplock.Hold

	if d.lock != nil {
		hold, err = d.lock.Acquire(ctx)
		if err != nil {
			return 0, fmt.Errorf("failed to wait for the lock of the group: %w", err)
		}
	}

	committed, err := d.runTransaction(ctx, session, group)
	sentCommits := commits.take(session.ID())

	if hold != nil {
		hold.Release(ctx)
	}

	if err != nil {
		return 0, fmt.Errorf("failed to write the group in a transaction: %w", err)
	}

	if committed.count == 0 {
		return 0, nil
	}

	last := committed.first + committed.count - 1

	d.times.add(writeTimes, committed.first, committed.from)
	mvcc.RecordRevision(d.resource, last)

	var slots []slotTime
	if !committed.from.IsZero() {
		slots = append(slots, slotTime{revision: committed.first - 1, at: committed.from})
	}

	if at := session.OperationTime(); at != nil && sentCommits == 1 {
		slots = append(slots, slotTime{revision: last, at: *at})
	}

	d.addPending(slots)

	return committed.first, nil
}

// runTransaction runs the transaction of the group until it commits, again after a transient error, within ctx.
func (d *Driver) runTransaction(
	ctx context.Context,
	session *mongo.Session,
	group *groupcommit.Group,
) (written, error) {
	retryWait := firstRetryWait

	for {
		committed, err := d.tryTransaction(ctx, session, group)
		if err != nil {
			runAgain := hasErrorLabel(err, labelTransientTransaction) && !groupcommit.Ended(ctx)
			if !runAgain {
				return written{}, err
			}

			transactionRetries.WithLabelValues(d.resource).Inc()

			select {
			case <-ctx.Done():
				return written{}, fmt.Errorf("failed to run the transaction again before the deadline of the group: %w", err)
			case <-time.After(rand.N(retryWait)): //nolint:gosec // The wait of a retry needs no secure random number.
			}

			retryWait = min(retryWait+retryWait/2, maxRetryWait)

			continue
		}

		return committed, nil
	}
}

// tryTransaction runs the transaction of the group once, and commits it, also with no write: the commit confirms reads.
func (d *Driver) tryTransaction(
	ctx context.Context,
	session *mongo.Session,
	group *groupcommit.Group,
) (written, error) {
	if err := session.StartTransaction(transactionOptions); err != nil {
		return written{}, fmt.Errorf("failed to start the transaction: %w", err)
	}

	committed, err := d.writeGroup(mongo.NewSessionContext(ctx, session), group)
	if err != nil {
		abortTransaction(ctx, session)

		return written{}, fmt.Errorf("failed to write the group: %w", err)
	}

	for {
		err := session.CommitTransaction(ctx)
		if err != nil {
			commitAgain := hasErrorLabel(err, labelUnknownCommitResult) && !isMaxTimeMSExpired(err) && !groupcommit.Ended(ctx)
			if commitAgain {
				continue
			}

			return written{}, fmt.Errorf("failed to commit the transaction: %w", err)
		}

		return committed, nil
	}
}

// abortTransaction aborts the transaction of session, and logs a failure: the server ends an abandoned transaction.
func abortTransaction(ctx context.Context, session *mongo.Session) {
	if err := session.AbortTransaction(context.WithoutCancel(ctx)); err != nil {
		klog.V(4).InfoS("Failed to abort a transaction", "err", err)
	}
}

// writeGroup is one run of the transaction: a find of the keys, the check, one increment of the counter, a bulk write.
func (d *Driver) writeGroup(ctx context.Context, group *groupcommit.Group) (written, error) {
	stored, err := d.storedEntries(ctx, group)
	if err != nil {
		return written{}, fmt.Errorf("failed to read the keys of the group: %w", err)
	}

	passed := group.Check(stored)
	if len(passed) == 0 {
		return written{}, nil
	}

	count := int64(len(passed))
	incrementedValue := options.FindOneAndUpdate().SetReturnDocument(options.After)

	var counter counterDocument

	err = d.meta.FindOneAndUpdate(ctx, counterFilter, increment(count), incrementedValue).Decode(&counter)
	if err != nil {
		return written{}, fmt.Errorf("failed to increment the counter of the revisions: %w", err)
	}

	result := written{
		first: counter.Value - count + 1,
		count: count,
	}

	session := mongo.SessionFromContext(ctx)
	if session != nil && session.OperationTime() != nil {
		result.from = *session.OperationTime()
	}

	if err := d.writeDocuments(ctx, passed, result.first); err != nil {
		return written{}, fmt.Errorf("failed to store the entries from the revision %d: %w", result.first, err)
	}

	return result, nil
}

// storedEntries returns the stored entries of the group in the snapshot of ctx, by key, with values only for a delete.
func (d *Driver) storedEntries(ctx context.Context, group *groupcommit.Group) (map[string]*mvcc.Entry, error) {
	keys := group.Keys()

	ids := make([]string, 0, len(keys))
	for _, key := range keys {
		ids = append(ids, encodeKey(key))
	}

	projection := entryRevisions
	if group.HasDelete() {
		projection = allFields
	}

	entries, err := d.find(
		ctx,
		bson.D{{Key: sharedtypes.MongoDBIDField, Value: bson.D{{Key: "$in", Value: ids}}}},
		0,
		projection,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to find the documents of the keys: %w", err)
	}

	stored := make(map[string]*mvcc.Entry, len(entries))
	for i := range entries {
		stored[entries[i].Key] = &entries[i]
	}

	return stored, nil
}

// increment returns the update of the counter by count. The transaction of a group writes no slot.
func increment(count int64) bson.D {
	return bson.D{{Key: "$inc", Value: bson.D{{Key: fieldValue, Value: count}}}}
}

// writeDocuments writes the documents of the passed writes from the revision first, in one ordered bulk write.
func (d *Driver) writeDocuments(ctx context.Context, passed []*groupcommit.Write, first int64) error {
	models := make([]mongo.WriteModel, 0, 2*len(passed))
	revision := first

	for _, write := range passed {
		id := encodeKey(write.Key)

		switch {
		case write.Replaced == nil:
			created := document(id, write.Value, revision, false)
			if d.history != nil {
				created = append(created, bson.E{Key: fieldCreatedAt, Value: d.history.Clock.Now()})
			}

			models = append(models, mongo.NewInsertOneModel().SetDocument(created))
		case write.Value != nil:
			updated := document(id, write.Value, revision, false)
			models = append(models, replaceEntry(id, write.Replaced, updated))
		default:
			tombstone := document(id, write.Replaced.Value, revision, true)
			deleteTombstone := mongo.NewDeleteOneModel().
				SetFilter(bson.D{{Key: sharedtypes.MongoDBIDField, Value: id}, {Key: fieldRev, Value: revision}})
			models = append(models, replaceEntry(id, write.Replaced, tombstone), deleteTombstone)
		}

		revision++
	}

	result, err := d.objects.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(true))
	if err != nil {
		return fmt.Errorf("failed to write the documents: %w", err)
	}

	writtenDocuments := result.InsertedCount + result.MatchedCount + result.DeletedCount
	if writtenDocuments != int64(len(models)) {
		return fmt.Errorf("the group wrote %d of its %d documents", writtenDocuments, len(models))
	}

	return nil
}

// replaceEntry returns the replace of the document of the stored entry by replacement, while it has its mod revision.
func replaceEntry(id string, stored *mvcc.Entry, replacement bson.D) mongo.WriteModel {
	return mongo.NewReplaceOneModel().
		SetFilter(bson.D{{Key: sharedtypes.MongoDBIDField, Value: id}, {Key: fieldRev, Value: stored.ModRevision}}).
		SetReplacement(replacement)
}

// hasErrorLabel reports whether err has the error label of MongoDB.
func hasErrorLabel(err error, label string) bool {
	var labeled mongo.LabeledError

	return errors.As(err, &labeled) && labeled.HasErrorLabel(label)
}

// isMaxTimeMSExpired reports whether err is MaxTimeMSExpired: the server ended the command at its time limit.
func isMaxTimeMSExpired(err error) bool {
	var commandErr mongo.CommandError

	return errors.As(err, &commandErr) && commandErr.IsMaxTimeMSExpiredError()
}
