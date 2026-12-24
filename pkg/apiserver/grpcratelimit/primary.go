package grpcratelimit

import (
	"context"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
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

// DefaultPrimaryLimits are the limits of the design: 2 requests of each node a minute, and 4 more INFO requests.
var DefaultPrimaryLimits = PrimaryLimits{
	Enabled:       true,
	PerMinute:     2,
	Burst:         2,
	InfoPerMinute: 4,
	InfoBurst:     4,
}

// perSecond returns the tokens that a bucket gets in a second, for a limit of perMinute requests a minute.
func perSecond(perMinute float64) rate.Limit {
	return rate.Limit(perMinute / time.Minute.Seconds())
}

// tier is a tier of the primary limits.
type tier string

const (
	// criticalTier is the main tier: a request with an incident of the status CRITICAL, WARNING or RESOLVED.
	criticalTier tier = "critical"
	// infoTier is the tier of a request whose incidents all have the status INFO.
	infoTier tier = "info"
)

// statusTiers gives the tier of each status of an incident.
var statusTiers = map[incidentv1.IncidentStatus]tier{
	incidentv1.IncidentStatus_CRITICAL: criticalTier,
	incidentv1.IncidentStatus_WARNING:  criticalTier,
	incidentv1.IncidentStatus_RESOLVED: criticalTier,
	incidentv1.IncidentStatus_INFO:     infoTier,
}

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

// tierOf returns the INFO tier for a request with only INFO incidents, and else the main tier.
func tierOf(req any) tier {
	call, _ := req.(*incidentv1.Incidents)
	current := criticalTier

	for i, incident := range call.GetIncidents() {
		incidentTier, ok := statusTiers[incident.GetStatus()]
		if !ok || (i > 0 && incidentTier != current) {
			return criticalTier
		}

		current = incidentTier
	}

	return current
}

// NewPrimaryInterceptor returns an interceptor that applies the primary limits, with bucketClock for its buckets.
func NewPrimaryInterceptor(limits PrimaryLimits, bucketClock clock.PassiveClock) grpc.UnaryServerInterceptor {
	if bucketClock == nil {
		bucketClock = clock.RealClock{}
	}

	RegisterMetrics()
	limitEnabled.WithLabelValues(limitPrimary).Set(1)

	criticalBuckets := newBuckets(
		perSecond(limits.PerMinute),
		limits.Burst,
		bucketCount.WithLabelValues(limitPrimary, string(criticalTier)),
	)
	infoBuckets := newBuckets(
		perSecond(limits.InfoPerMinute),
		limits.InfoBurst,
		bucketCount.WithLabelValues(limitPrimary, string(infoTier)),
	)

	tiers := map[tier]tierLimits{
		criticalTier: {
			buckets:   criticalBuckets,
			requests:  "request",
			perMinute: limits.PerMinute,
			burst:     limits.Burst,
		},
		infoTier: {
			buckets:   infoBuckets,
			requests:  "INFO request",
			perMinute: limits.InfoPerMinute,
			burst:     limits.InfoBurst,
		},
	}

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		requestTier := tierOf(req)
		limitsOfTier := tiers[requestTier]
		nodeName := grpcauth.CallerFromContext(ctx).Node

		_, _, ok := limitsOfTier.buckets.reserve(bucketClock.Now(), []string{nodeName})
		if !ok {
			refusals.WithLabelValues(limitPrimary, string(requestTier)).Inc()

			return nil, status.Errorf(
				codes.ResourceExhausted,
				"the node %s has no %s left: the primary limit is %g %ss a minute with a burst of %d",
				nodeName,
				limitsOfTier.requests,
				limitsOfTier.perMinute,
				limitsOfTier.requests,
				limitsOfTier.burst,
			)
		}

		return handler(ctx, req)
	}
}
