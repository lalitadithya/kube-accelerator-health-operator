package grpcratelimit

import (
	"context"
	"time"

	"golang.org/x/time/rate"
)

// bucket is the token bucket of a key, and the time of its last use.
type bucket struct {
	// limiter is the token bucket.
	limiter *rate.Limiter
	// lastUse is the time of the last use of the bucket.
	lastUse time.Time
}

// DefaultMaxCallsInFlight is the default limit of the calls that each replica runs at one time.
const DefaultMaxCallsInFlight = 500

const (
	// labelLimit is the label of the limit.
	labelLimit = "limit"
	// labelTier is the label of the tier of the primary limit.
	labelTier = "tier"
)

// The limits, in the labels of the metrics.
const (
	// limitPrimary is the label of the primary limits.
	limitPrimary = "primary"
	// limitSecondary is the label of the secondary limits.
	limitSecondary = "secondary"
	// limitInFlight is the label of the limit of calls in flight.
	limitInFlight = "inflight"
)

// PrimaryLimits are the primary limits: the requests of each node in a minute, and their burst, in two tiers.
type PrimaryLimits struct {
	// Enabled turns on the limits of both tiers.
	Enabled bool

	// PerMinute is the number of the requests of each node in a minute, in the main tier.
	PerMinute float64
	// Burst is the number of the requests of each node at one time, in the main tier.
	Burst int

	// InfoPerMinute is the number of the requests of each node in a minute, in the INFO tier.
	InfoPerMinute float64
	// InfoBurst is the number of the requests of each node at one time, in the INFO tier.
	InfoBurst int
}

// tier is a tier of the primary limits.
type tier string

const (
	// criticalTier is the main tier: a request with an incident of the status CRITICAL, WARNING or RESOLVED.
	criticalTier tier = "critical"
	// infoTier is the tier of a request whose incidents all have the status INFO.
	infoTier tier = "info"
)

// tierLimits are the buckets of a tier, and the limits that a refusal tells.
type tierLimits struct {
	// buckets are the token buckets of the tier, one for each node.
	buckets *buckets
	// requests names the requests of the tier in a refusal, such as "INFO request".
	requests string
	// perMinute is the number of the requests of each node in a minute, for a refusal.
	perMinute float64
	// burst is the number of the requests of each node at one time, for a refusal.
	burst int
}

// ImpactsOf returns the keys of the impacts of a request, in order and with no repeat.
type ImpactsOf func(ctx context.Context, req any) []string

// reservationsKey is the key of the reservations in the context of a request.
type reservationsKey struct{}
