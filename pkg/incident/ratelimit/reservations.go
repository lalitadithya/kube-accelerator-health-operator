package ratelimit

import (
	"time"

	"golang.org/x/time/rate"
)

// Reservations are the tokens of the secondary limits that the interceptor took for a request; not for concurrent use.
type Reservations struct {
	// at is the time of the reservations: a cancel at a later time gives no token back.
	at time.Time
	// byKey are the reservations that Commit did not keep, by the key of their impact.
	byKey map[string]*rate.Reservation
}

// Commit keeps the tokens of the impacts: their state changed. A key with no reservation does nothing.
func (r *Reservations) Commit(keys ...string) {
	if r == nil {
		return
	}

	for _, key := range keys {
		delete(r.byKey, key)
	}
}

// Settle gives back each token that Commit did not keep.
func (r *Reservations) Settle() {
	for _, reservation := range r.byKey {
		reservation.CancelAt(r.at)
	}
}
