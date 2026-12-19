package grpcauth

// This file is the metrics of the authentication and of the authorization of the gRPC API, on /metrics of the
// apiserver. The gRPC code of a refusal mixes reasons, so each check counts its own refusals with their reason. The
// REST client metrics of the apiserver have the count and the duration of the TokenReviews.

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The namespace and the subsystem of the metrics of the package.
const (
	metricsNamespace = "accelerator_health"
	metricsSubsystem = "grpc"
)

// The reasons of a refusal, in the metric authRefusals. They are the names of NVSentinel where they exist.
const (
	// reasonMissing is a request with no token.
	reasonMissing = "token_missing"
	// reasonMalformed is an authorization header that is not one Bearer token.
	reasonMalformed = "malformed_credentials"
	// reasonInvalid is a token that the TokenReview does not authenticate.
	reasonInvalid = "token_invalid"
	// reasonAudienceMismatch is a token for another audience.
	reasonAudienceMismatch = "audience_mismatch"
	// reasonReviewAmbiguous is a TokenReview with two values of a field of the pod or of the node.
	reasonReviewAmbiguous = "review_ambiguous"
	// reasonValidatorTimeout is a TokenReview that the end of the request of the caller stopped.
	reasonValidatorTimeout = "validator_timeout"
	// reasonValidatorUnavailable is a TokenReview that failed with an error that can go away.
	reasonValidatorUnavailable = "validator_unavailable"
	// reasonValidatorError is a TokenReview that failed permanently.
	reasonValidatorError = "validator_error"
	// reasonUnboundToken is a token with no pod.
	reasonUnboundToken = "unbound_token"
	// reasonNodeClaimAbsent is a token of a pod with no node.
	reasonNodeClaimAbsent = "node_claim_absent"
	// reasonNodeMismatch is a node-local caller that reports for another node.
	reasonNodeMismatch = "node_mismatch"
	// crossNodePrefix marks the reason of a privileged caller, which may report for each node.
	crossNodePrefix = "cross_node_"
)

// The scopes of an authorized request, in the metric authDecisions.
const (
	scopeNodeLocal  = "node_local"
	scopePrivileged = "privileged"
)

// The results of a read of the cache of the verdicts, in the metric tokenCacheRequests.
const (
	cacheHit  = "hit"
	cacheMiss = "miss"
)

var (
	// authDecisions counts the authorized requests by the scope of the caller.
	// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: authDecisions
	authDecisions = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: metricsSubsystem,
		Name:      "auth_decisions_total",
		Help: "The requests that the gRPC API authorized, by the scope of the caller: node_local or " +
			"privileged.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"scope"})

	// authRefusals counts the requests that the authentication or the authorization refused, by reason.
	// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: authViolations
	authRefusals = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      metricsSubsystem,
		Name:           "auth_refusals_total",
		Help:           "The requests that the authentication or the authorization of the gRPC API refused, by reason.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"reason"})

	// tokenCacheRequests counts the reads of the cache of the verdicts, by result: hit or miss.
	tokenCacheRequests = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      metricsSubsystem,
		Name:           "token_cache_requests_total",
		Help:           "The reads of the cache of the token verdicts of the gRPC API, by result: hit or miss.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"result"})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the authentication and of the authorization to the registry of /metrics. Each
// scope, reason and result starts at 0, so that an alert sees the first refusal. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(authDecisions, authRefusals, tokenCacheRequests)

		for _, scope := range []string{scopeNodeLocal, scopePrivileged} {
			authDecisions.WithLabelValues(scope)
		}

		for _, reason := range []string{reasonMissing, reasonMalformed, reasonInvalid, reasonAudienceMismatch,
			reasonReviewAmbiguous, reasonValidatorTimeout, reasonValidatorUnavailable, reasonValidatorError,
			reasonUnboundToken, crossNodePrefix + reasonUnboundToken, reasonNodeClaimAbsent,
			crossNodePrefix + reasonNodeClaimAbsent, reasonNodeMismatch} {
			authRefusals.WithLabelValues(reason)
		}

		for _, result := range []string{cacheHit, cacheMiss} {
			tokenCacheRequests.WithLabelValues(result)
		}
	})
}

// refuse counts a refusal with the reason, and returns err.
func refuse(reason string, err error) error {
	authRefusals.WithLabelValues(reason).Inc()

	return err
}
