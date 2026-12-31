package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// requestEnds counts each end of a RemediationRequest once when the watch of the leader sees it, else never.
var requestEnds = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "accelerator_health_remediation_requests_total",
		Help: "The RemediationRequests that ended, by recovery action and result (Succeeded, Failed or Refused): the " +
			"watch of the leader counts each end once, and an end at a change of leader can go uncounted.",
	},
	[]string{"action", "result"},
)

// init registers the metrics of the package in the registry of controller-runtime.
func init() {
	metrics.Registry.MustRegister(requestEnds)
}

// registerRequestEnds adds 0 for each result of each action of actions to the counter of the ends of the requests.
func registerRequestEnds(actions []string) {
	for _, action := range actions {
		requestEnds.WithLabelValues(action, string(sharedtypes.RequestStateSucceeded))
		requestEnds.WithLabelValues(action, string(sharedtypes.RequestStateFailed))
		requestEnds.WithLabelValues(action, string(remediationrequests.StateRefused))
	}
}
