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

// SecondaryLimits are the secondary limits: the state changes of each impact of a node in a window. A token bucket
// keeps them: the burst is Changes, and the bucket gets Changes tokens in each Window.
type SecondaryLimits struct {
	// Enabled turns the limits on. With false, the apiserver installs no interceptor of the secondary limits, and the
	// incident service commits and settles no token.
	Enabled bool

	Changes int
	Window  time.Duration
}

// DefaultSecondaryLimits are the secondary limits of the design: 2 state changes of each impact of a node in 5
// minutes.
var DefaultSecondaryLimits = SecondaryLimits{Enabled: true, Changes: 2, Window: 5 * time.Minute}

// limit returns the tokens that the bucket of an impact gets in a second.
func (l SecondaryLimits) limit() rate.Limit {
	return rate.Limit(float64(l.Changes) / l.Window.Seconds())
}

// ImpactsOf returns the keys of the impacts of a request, in order and with no repeat: the node and the impacted
// entity of each incident. An error refuses the request with InvalidArgument. The incident service gives it for its
// batches, and uses the same keys when it commits.
type ImpactsOf func(req any) ([]string, error)

// NewSecondaryInterceptor returns an interceptor of the method that applies the secondary limits, after the primary
// limits. It takes one token from the bucket of each impact of the request, and puts the reservations in the context
// of the handler. When one impact has no token at once, the request is ResourceExhausted, it takes no token, and the
// handler does not run. A request of another method goes to the handler. A nil clock is the real clock.
//
// Only the handler knows whether a write changes the state of an impact. Thus the handler commits the tokens of the
// changed impacts, and gives the other tokens back (see Reservations). While an impact has no token, the interceptor
// refuses each request for the impact. It also refuses a resend that would change nothing: it cannot know that without
// the stored state. The plugin sends the request again later.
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

		// The handler settles. A second settle here gives the tokens back also after a handler that does not.
		defer reservations.Settle()

		return handler(context.WithValue(ctx, reservationsKey{}, reservations), req)
	}
}

// reservationsKey is the key of the reservations in the context of a request.
type reservationsKey struct{}

// Reservations are the tokens of the secondary limits that the interceptor took for the impacts of one request. The
// handler commits the tokens of the impacts whose stored state changed, and then settles: Settle gives each other
// token back. It is not for concurrent use.
type Reservations struct {
	// at is the time of the reservations. A cancel at a later time gives no token back: x/time/rate then takes the
	// reserved action as done.
	at      time.Time
	byKey   map[string]*rate.Reservation
	settled bool
}

// ReservationsFromContext returns the reservations of the request, or nil. The methods of a nil *Reservations do
// nothing.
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

// Settle gives back each token that Commit did not keep: the impacts that did not change, and all the impacts of a
// request that failed or wrote nothing. A second Settle does nothing.
func (r *Reservations) Settle() {
	if r == nil || r.settled {
		return
	}

	r.settled = true

	for _, reservation := range r.byKey {
		reservation.CancelAt(r.at)
	}
}
