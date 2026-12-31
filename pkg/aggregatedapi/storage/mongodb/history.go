package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"k8s.io/klog/v2"
)

// noExpiries is the stage of the change stream of the history that drops the deletes of the TTL index.
var noExpiries = bson.D{{
	Key:   matchStage,
	Value: bson.D{{Key: "operationType", Value: bson.D{{Key: "$ne", Value: operationDelete}}}},
}}

// createTTLIndex creates the TTL index of the history, or sets the retention in the index of an earlier start.
func (d *Driver) createTTLIndex(ctx context.Context) error {
	seconds := int64(d.history.Retention / time.Second)
	if seconds < 0 || seconds > math.MaxInt32 {
		return fmt.Errorf("the retention %s is out of the range of a TTL index of MongoDB", d.history.Retention)
	}

	expireAfter := int32(seconds)
	index := mongo.IndexModel{
		Keys: bson.D{{Key: fieldCreatedAt, Value: 1}},
		Options: options.Index().
			SetName(ttlIndex).
			SetExpireAfterSeconds(expireAfter),
	}

	_, err := d.objects.Indexes().CreateOne(ctx, index)
	if err != nil {
		var commandErr mongo.CommandError

		otherRetention := errors.As(err, &commandErr) && commandErr.Code == codeIndexOptionsConflict
		if !otherRetention {
			return fmt.Errorf("failed to create the TTL index of %s: %w", d.objects.Name(), err)
		}

		setRetention := bson.D{
			{Key: "collMod", Value: d.objects.Name()},
			{Key: "index", Value: bson.D{{Key: "name", Value: ttlIndex}, {Key: "expireAfterSeconds", Value: expireAfter}}},
		}

		if err := d.objects.Database().RunCommand(ctx, setRetention).Err(); err != nil {
			return fmt.Errorf(
				"failed to run collMod to set the retention %s in the TTL index %s of %s: %w",
				d.history.Retention,
				ttlIndex,
				d.objects.Name(),
				err,
			)
		}
	}

	return nil
}

// readAges sets the age of the oldest entry of the history at the start and at each agePeriod, until ctx ends.
func (d *Driver) readAges(ctx context.Context) {
	ticker := time.NewTicker(agePeriod)
	defer ticker.Stop()

	for {
		if err := d.readOldestAge(ctx); err != nil && ctx.Err() == nil {
			klog.V(2).InfoS("Failed to read the age of the oldest entry of the history", "resource", d.resource, "err", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// readOldestAge sets the metric of the age of the oldest entry of the history, from the TTL index, or 0 for none.
func (d *Driver) readOldestAge(ctx context.Context) error {
	findOldest := options.FindOne().
		SetSort(bson.D{{Key: fieldCreatedAt, Value: 1}}).
		SetProjection(bson.D{{Key: fieldCreatedAt, Value: 1}})

	var oldest insertTime

	err := d.objects.FindOne(ctx, bson.D{}, findOldest).Decode(&oldest)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			oldestEntryAge.WithLabelValues(d.resource).Set(0)

			return nil
		}

		return fmt.Errorf("failed to find the oldest entry of %s: %w", d.objects.Name(), err)
	}

	oldestEntryAge.WithLabelValues(d.resource).Set(d.history.Clock.Since(oldest.CreatedAt).Seconds())

	return nil
}
