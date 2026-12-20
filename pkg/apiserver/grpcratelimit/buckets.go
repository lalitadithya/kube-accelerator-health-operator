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

	// mu guards entries and lastSweep.
	mu sync.Mutex
	// entries are the buckets by key.
	entries map[string]*bucket
	// lastSweep is the time of the last sweep.
	lastSweep time.Time
}

// bucket is the token bucket of a key, and the time of its last use.
type bucket struct {
	// limiter is the token bucket.
	limiter *rate.Limiter
	// last is the time of the last use of the bucket.
	last time.Time
}

// newBuckets returns the buckets of limit tokens a second, with a burst. The gauge size gets their number.
func newBuckets(limit rate.Limit, burst int, size metrics.GaugeMetric) *buckets {
	return &buckets{
		limit:   limit,
		burst:   burst,
		idle:    time.Duration(float64(burst) / float64(limit) * float64(time.Second)),
		size:    size,
		entries: make(map[string]*bucket),
	}
}

// reserve takes one token from the bucket of each key, or takes none and returns the first empty key and its wait.
func (b *buckets) reserve(now time.Time, keys []string) ([]*rate.Reservation, string, time.Duration, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.sweep(now)

	reservations := make([]*rate.Reservation, 0, len(keys))

	for _, key := range keys {
		entry, ok := b.entries[key]
		if !ok {
			entry = &bucket{limiter: rate.NewLimiter(b.limit, b.burst)}
			b.entries[key] = entry
			b.size.Set(float64(len(b.entries)))
		}

		entry.last = now

		reservation := entry.limiter.ReserveN(now, 1)
		if delay := reservation.DelayFrom(now); !reservation.OK() || delay > 0 {
			reservation.CancelAt(now)

			for _, taken := range reservations {
				taken.CancelAt(now)
			}

			return nil, key, delay, false
		}

		reservations = append(reservations, reservation)
	}

	return reservations, "", 0, true
}

// sweep drops the buckets with no use for the idle time. It runs at most once in the idle time, so it costs little.
func (b *buckets) sweep(now time.Time) {
	if now.Sub(b.lastSweep) < b.idle {
		return
	}

	for key, entry := range b.entries {
		if now.Sub(entry.last) >= b.idle {
			delete(b.entries, key)
		}
	}

	b.size.Set(float64(len(b.entries)))
	b.lastSweep = now
}
