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
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// PrimaryLimits are the primary limits: the requests of each node in a minute, and their burst, in two tiers. Each
// tier has a bucket of its own for each node.
type PrimaryLimits struct {
	// Enabled turns the limits of both tiers on. With false, the apiserver installs no interceptor of the primary
	// limits.
	Enabled bool

	// PerMinute and Burst are the limits of the main tier: each request that is not of the INFO tier.
	PerMinute float64
	Burst     int

	// InfoPerMinute and InfoBurst are the limits of the INFO tier: a request whose incidents all have the status INFO.
	InfoPerMinute float64
	InfoBurst     int
}

// DefaultPrimaryLimits are the primary limits of the design: 2 requests a minute for each node, and 4 more requests a
// minute of INFO incidents.
var DefaultPrimaryLimits = PrimaryLimits{Enabled: true, PerMinute: 2, Burst: 2, InfoPerMinute: 4, InfoBurst: 4}

// perSecond returns the tokens that a bucket gets in a second, for a limit of perMinute requests a minute.
func perSecond(perMinute float64) rate.Limit {
	return rate.Limit(perMinute / time.Minute.Seconds())
}

// tier is a tier of the primary limits.
type tier string

const (
	// criticalTier is the main tier: a request with an incident of the status CRITICAL, WARNING or RESOLVED. RESOLVED
	// carries no severity, so the end of an information counts here too.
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
	buckets *buckets
	// requests names the requests of the tier in a refusal, such as "INFO request".
	requests  string
	perMinute float64
	burst     int
}

// tierOf returns the tier of a request: the tier of its incidents when they all have the same tier, else the main
// tier, which has the strictest limits. Thus a request is of the INFO tier only when each of its incidents has the
// status INFO. A request with no incident, or with a status that the proto does not name, is of the main tier.
func tierOf(req any) tier {
	incidents, _ := req.(*incidentv1.Incidents)
	current := criticalTier

	for i, incident := range incidents.GetIncidents() {
		t, ok := statusTiers[incident.GetStatus()]
		if !ok || (i > 0 && t != current) {
			return criticalTier
		}

		current = t
	}

	return current
}

// NewPrimaryInterceptor returns an interceptor of the method that applies the primary limits to each request, after
// the authorization, in the tier of tierOf. A request of a node-local caller counts for the node of its token. A
// request of a privileged caller counts for each node of its batch, and each of these nodes must allow it. Thus a
// monitor of many nodes does not use the requests of one node.
//
// Over a limit, the request is ResourceExhausted, and it takes no token. The handler does not run. A request of
// another method goes to the handler. A nil clock is the real clock.
func NewPrimaryInterceptor(method string, nodesOf grpcauth.NodesOf, limits PrimaryLimits,
	c clock.PassiveClock) grpc.UnaryServerInterceptor {
	if c == nil {
		c = clock.RealClock{}
	}

	RegisterMetrics()

	tiers := map[tier]tierLimits{
		criticalTier: {buckets: newBuckets(perSecond(limits.PerMinute), limits.Burst,
			bucketCount.WithLabelValues(limitPrimary, string(criticalTier))), requests: "request",
			perMinute: limits.PerMinute, burst: limits.Burst},
		infoTier: {buckets: newBuckets(perSecond(limits.InfoPerMinute), limits.InfoBurst,
			bucketCount.WithLabelValues(limitPrimary, string(infoTier))), requests: "INFO request",
			perMinute: limits.InfoPerMinute, burst: limits.InfoBurst},
	}

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != method {
			return handler(ctx, req)
		}

		caller := grpcauth.CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		keys := []string{caller.NodeName}

		if caller.Privileged {
			nodes, err := nodesOf(req)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}

			keys = nodes
		}

		tierName := tierOf(req)

		t := tiers[tierName]
		if _, node, wait, ok := t.buckets.reserve(c.Now(), keys); !ok {
			refusals.WithLabelValues(limitPrimary, string(tierName)).Inc()

			return nil, status.Errorf(codes.ResourceExhausted, "the node %s has no %s left: the primary limit is %g "+
				"%ss a minute with a burst of %d; try again in %s", node, t.requests, t.perMinute, t.requests, t.burst,
				wait.Round(time.Second))
		}

		return handler(ctx, req)
	}
}
