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

// statusTiers gives the tier of each status of an incident.
var statusTiers = map[incidentv1.IncidentStatus]tier{
	incidentv1.IncidentStatus_CRITICAL: criticalTier,
	incidentv1.IncidentStatus_WARNING:  criticalTier,
	incidentv1.IncidentStatus_RESOLVED: criticalTier,
	incidentv1.IncidentStatus_INFO:     infoTier,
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
