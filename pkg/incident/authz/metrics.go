package authz

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// authDecisions counts the authorized requests by the subresource of incidents that allows them.
	// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: authDecisions
	authDecisions = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemGRPC,
			Name:      "auth_decisions_total",
			Help: "The requests that the gRPC API authorized, by the subresource of incidents that allows them: " +
				"self-info, self-all or any-all.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"subresource"},
	)

	// registerMetrics registers the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics registers the metrics, and sets each subresource to 0, once.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(authDecisions)

		subresources := []sharedtypes.Subresource{
			sharedtypes.SubresourceSelfInfo,
			sharedtypes.SubresourceSelfAll,
			sharedtypes.SubresourceAnyAll,
		}

		for _, subresource := range subresources {
			authDecisions.WithLabelValues(string(subresource))
		}
	})
}
