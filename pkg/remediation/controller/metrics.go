package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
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
