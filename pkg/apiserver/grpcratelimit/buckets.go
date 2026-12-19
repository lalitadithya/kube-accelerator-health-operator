// Package grpcratelimit holds the rate limits of the incident gRPC API, as gRPC interceptors. The design of the
// pipeline has two kinds of limits. The primary limits stop a client that floods the apiserver with requests: the
// requests of INFO incidents only have a tier of their own. The secondary limits stop a client that changes the state
// of an incident too frequently: each change is a write of the Incident. Each limit is a token bucket of
// golang.org/x/time/rate for each key.
//
// Each replica of the apiserver keeps its own limits, with no shared state. Thus the limit of the cluster is up to the
// number of the replicas times each limit.
package grpcratelimit

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
	"k8s.io/component-base/metrics"
)

// buckets keeps a token bucket for each key. It drops the bucket of a key with no use for the time that fills an empty
// bucket: then a new bucket is the same. Thus its memory has a bound: the keys of the last fill time.
type buckets struct {
	limit rate.Limit
	burst int
	// idle is the time that fills an empty bucket.
	idle time.Duration
	// size is the gauge of the number of the buckets.
	size metrics.GaugeMetric

	mu        sync.Mutex
	entries   map[string]*bucket
	lastSweep time.Time
}

// bucket is the token bucket of a key, and the time of its last use.
type bucket struct {
	limiter *rate.Limiter
	last    time.Time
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

// reserve takes one token at now from the bucket of each key, when each bucket has a token at once. Else it takes
// none, and returns the first key with no token, and the time until that key has a token. Each reservation gives its
// token back with CancelAt.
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
