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
var DefaultSecondaryLimits = SecondaryLimits{Enabled: true, Changes: 2, Window: 5 * time.Minute}

// limit returns the tokens that the bucket of an impact gets in a second.
func (l SecondaryLimits) limit() rate.Limit {
	return rate.Limit(float64(l.Changes) / l.Window.Seconds())
}

// ImpactsOf returns the keys of the impacts of a request, in order and with no repeat, or an error for a bad request.
type ImpactsOf func(req any) ([]string, error)

// NewSecondaryInterceptor returns an interceptor of the method that applies the secondary limits with the clock c.
func NewSecondaryInterceptor(method string, impactsOf ImpactsOf, limits SecondaryLimits,
	c clock.PassiveClock) grpc.UnaryServerInterceptor {
	if c == nil {
		c = clock.RealClock{}
	}

	RegisterMetrics()

	impacts := newBuckets(limits.limit(), limits.Changes, bucketCount.WithLabelValues(limitSecondary, ""))

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != method {
			return handler(ctx, req)
		}

		keys, err := impactsOf(req)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		now := c.Now()

		taken, key, wait, ok := impacts.reserve(now, keys)
		if !ok {
			refusals.WithLabelValues(limitSecondary, "").Inc()

			return nil, status.Errorf(codes.ResourceExhausted, "the impact %s has no state change left: the "+
				"secondary limit is %d state changes in %s; try again in %s", key, limits.Changes, limits.Window,
				wait.Round(time.Second))
		}

		reservations := &Reservations{at: now, byKey: make(map[string]*rate.Reservation, len(keys))}
		for i, key := range keys {
			reservations.byKey[key] = taken[i]
		}

		defer reservations.Settle()

		return handler(context.WithValue(ctx, reservationsKey{}, reservations), req)
	}
}

// reservationsKey is the key of the reservations in the context of a request.
type reservationsKey struct{}

// Reservations are the tokens of the secondary limits that the interceptor took for a request; not for concurrent use.
type Reservations struct {
	// at is the time of the reservations: a cancel at a later time gives no token back.
	at time.Time
	// byKey are the reservations that Commit did not keep, by the key of their impact.
	byKey map[string]*rate.Reservation
	// settled tells that Settle ran.
	settled bool
}

// ReservationsFromContext returns the reservations of the request, or a nil *Reservations whose methods do nothing.
func ReservationsFromContext(ctx context.Context) *Reservations {
	reservations, _ := ctx.Value(reservationsKey{}).(*Reservations)

	return reservations
}

// Commit keeps the tokens of the impacts: their state changed. A key with no reservation does nothing.
func (r *Reservations) Commit(keys ...string) {
	if r == nil || r.settled {
		return
	}

	for _, key := range keys {
		delete(r.byKey, key)
	}
}

// Settle gives back each token that Commit did not keep; a second Settle does nothing.
func (r *Reservations) Settle() {
	if r == nil || r.settled {
		return
	}

	r.settled = true

	for _, reservation := range r.byKey {
		reservation.CancelAt(r.at)
	}
}
