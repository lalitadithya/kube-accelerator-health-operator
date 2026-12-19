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

// RequestLimits are the primary limits: the requests of each node in a minute, and their burst.
type RequestLimits struct {
	RequestsPerMinute float64
	Burst             int
}

// DefaultRequestLimits are the primary limits of the design: 2 requests a minute for each node.
var DefaultRequestLimits = RequestLimits{RequestsPerMinute: 2, Burst: 2}

// limit returns the tokens that the bucket of a node gets in a second.
func (l RequestLimits) limit() rate.Limit {
	return rate.Limit(l.RequestsPerMinute / time.Minute.Seconds())
}

// tier is a tier of the primary limits. The design has a second tier for the incidents of the status INFO, with 4
// requests a minute. IncidentStatus has no such status yet. When it gets one, statusTiers gives it the info tier, and
// the info tier gets limits of its own.
type tier string

// criticalTier is the tier of the incidents with the status CRITICAL, WARNING or RESOLVED.
const criticalTier tier = "critical"

// statusTiers gives the tier of each status of an incident.
var statusTiers = map[incidentv1.IncidentStatus]tier{
	incidentv1.IncidentStatus_CRITICAL: criticalTier,
	incidentv1.IncidentStatus_WARNING:  criticalTier,
	incidentv1.IncidentStatus_RESOLVED: criticalTier,
}

// tierOf returns the tier of a request: the tier of its incidents when they all have the same tier, else the
// critical tier, which has the strictest limits.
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

// NewRequestInterceptor returns an interceptor of the method that applies the primary limits to each request, after
// the authorization. A request of a node-local caller counts for the node of its token. A request of a privileged
// caller counts for each node of its batch, and each of these nodes must allow it. Thus a monitor of many nodes does
// not use the requests of one node. Over a limit, the request is ResourceExhausted, and it takes no token. The handler
// does not run. A request of another method goes to the handler. A nil clock is the real clock.
func NewRequestInterceptor(method string, nodesOf grpcauth.NodesOf, limits RequestLimits,
	c clock.PassiveClock) grpc.UnaryServerInterceptor {
	if c == nil {
		c = clock.RealClock{}
	}

	tiers := map[tier]*buckets{
		criticalTier: newBuckets(limits.limit(), limits.Burst),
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

		if _, node, wait, ok := tiers[tierOf(req)].reserve(c.Now(), keys); !ok {
			return nil, status.Errorf(codes.ResourceExhausted, "the node %s has no request left: the limit is %g "+
				"requests a minute with a burst of %d; try again in %s", node, limits.RequestsPerMinute, limits.Burst,
				wait.Round(time.Second))
		}

		return handler(ctx, req)
	}
}
