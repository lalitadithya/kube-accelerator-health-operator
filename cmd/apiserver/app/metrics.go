package app

// This file is the metrics of the process that its packages do not register.

import (
	"sync"

	"k8s.io/component-base/metrics/legacyregistry"
	// The import registers the metrics of client-go on the registry of /metrics, as in the kube-apiserver: the
	// rest_client metrics of the TokenReviews, of the Node reads, of the breaker watch and of the writes of the CRD
	// mode. client-go takes one registration in a process, and the package of controller-runtime that the apiserver
	// links also registers. A spec checks that the registry of the apiserver has the latency of the requests.
	_ "k8s.io/component-base/metrics/prometheus/restclient"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// registerMetrics makes sure that the shared metrics register once in the process.
var registerMetrics sync.Once

// registerSharedMetrics adds the metrics of the packages that the controller-manager also uses to the registry of
// /metrics. Each binary serves another registry, so such a package registers nothing. The safeguards of the incident
// service evaluate the rule sets. A second call does nothing.
func registerSharedMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.RawMustRegister(ruleset.Metrics()...)
	})
}
