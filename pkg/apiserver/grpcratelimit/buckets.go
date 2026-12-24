package grpcratelimit

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/component-base/metrics"
)

// buckets keeps a token bucket for each key, and drops the bucket of a key with no use for the idle time.
type buckets struct {
	// limit is the number of the tokens that a bucket gets in a second.
	limit rate.Limit
	// burst is the size of a bucket.
	burst int
	// idle is the time that fills an empty bucket: after it, a new bucket is the same.
	idle time.Duration
	// size is the gauge of the number of the buckets.
	size metrics.GaugeMetric

	// mu guards keyBuckets and lastSweep.
	mu sync.Mutex
	// keyBuckets are the buckets by key.
	keyBuckets map[string]*bucket
	// lastSweep is the time of the last sweep.
	lastSweep time.Time
}

// bucket is the token bucket of a key, and the time of its last use.
type bucket struct {
	// limiter is the token bucket.
	limiter *rate.Limiter
	// lastUse is the time of the last use of the bucket.
	lastUse time.Time
}

// newBuckets returns the buckets of limit tokens a second, with a burst. The gauge size gets their number.
func newBuckets(limit rate.Limit, burst int, size metrics.GaugeMetric) *buckets {
	return &buckets{
		limit:      limit,
		burst:      burst,
		idle:       time.Duration(float64(burst) / float64(limit) * float64(time.Second)),
		size:       size,
		keyBuckets: make(map[string]*bucket),
	}
}

// reserve takes one token from the bucket of each key, or takes none and returns the first empty key.
func (b *buckets) reserve(now time.Time, keys []string) ([]*rate.Reservation, string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.sweep(now)

	reservations := make([]*rate.Reservation, 0, len(keys))

	for _, key := range keys {
		keyBucket, ok := b.keyBuckets[key]
		if !ok {
			keyBucket = &bucket{limiter: rate.NewLimiter(b.limit, b.burst)}
			b.keyBuckets[key] = keyBucket
			b.size.Set(float64(len(b.keyBuckets)))
		}

		keyBucket.lastUse = now

		reservation := keyBucket.limiter.ReserveN(now, 1)
		if !reservation.OK() || reservation.DelayFrom(now) > 0 {
			reservation.CancelAt(now)

			for _, taken := range reservations {
				taken.CancelAt(now)
			}

			return nil, key, false
		}

		reservations = append(reservations, reservation)
	}

	return reservations, "", true
}

// sweep drops the buckets with no use for the idle time. It runs at most once in the idle time, so it costs little.
func (b *buckets) sweep(now time.Time) {
	if now.Sub(b.lastSweep) < b.idle {
		return
	}

	for key, keyBucket := range b.keyBuckets {
		if now.Sub(keyBucket.lastUse) >= b.idle {
			delete(b.keyBuckets, key)
		}
	}

	b.size.Set(float64(len(b.keyBuckets)))
	b.lastSweep = now
}
