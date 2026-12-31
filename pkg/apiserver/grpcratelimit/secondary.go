package grpcratelimit

import (
	"context"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/clock"
)

// SecondaryLimits are the secondary limits: the state changes of each impact of a node in a window.
type SecondaryLimits struct {
	// Enabled turns on the limits.
	Enabled bool

	// Changes is the number of the state changes of each impact in Window, and the burst of its bucket.
	Changes int
	// Window is the time in which the bucket of an impact gets Changes tokens.
	Window time.Duration
}

// DefaultSecondaryLimits are the secondary limits of the design: 2 state changes of each impact of a node in 5 minutes.
var DefaultSecondaryLimits = SecondaryLimits{
	Enabled: true,
	Changes: 2,
	Window:  5 * time.Minute,
}

// limit returns the tokens that the bucket of an impact gets in a second.
func (l SecondaryLimits) limit() rate.Limit {
	return rate.Limit(float64(l.Changes) / l.Window.Seconds())
}

// NewSecondaryInterceptor returns an interceptor that applies the secondary limits, with bucketClock for its buckets.
func NewSecondaryInterceptor(
	impactsOf ImpactsOf,
	limits SecondaryLimits,
	bucketClock clock.PassiveClock,
) grpc.UnaryServerInterceptor {
	if bucketClock == nil {
		bucketClock = clock.RealClock{}
	}

	RegisterMetrics()
	limitEnabled.WithLabelValues(limitSecondary).Set(1)

	impactBuckets := newBuckets(limits.limit(), limits.Changes, bucketCount.WithLabelValues(limitSecondary, ""))

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		keys := impactsOf(ctx, req)
		now := bucketClock.Now()

		taken, emptyKey, ok := impactBuckets.reserve(now, keys)
		if !ok {
			refusals.WithLabelValues(limitSecondary, "").Inc()

			return nil, status.Errorf(
				codes.ResourceExhausted,
				"the impact %s has no state change left: the secondary limit is %d state changes in %s",
				emptyKey,
				limits.Changes,
				limits.Window,
			)
		}

		reservations := &Reservations{at: now, byKey: make(map[string]*rate.Reservation, len(keys))}
		for i, key := range keys {
			reservations.byKey[key] = taken[i]
		}

		defer reservations.Settle()

		return handler(context.WithValue(ctx, reservationsKey{}, reservations), req)
	}
}

// ReservationsFromContext returns the reservations of the request, or a nil *Reservations whose methods do nothing.
func ReservationsFromContext(ctx context.Context) *Reservations {
	reservations, _ := ctx.Value(reservationsKey{}).(*Reservations)

	return reservations
}
