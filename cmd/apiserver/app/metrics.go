package app

import (
	"sync"

	"k8s.io/component-base/metrics/legacyregistry"
	_ "k8s.io/component-base/metrics/prometheus/restclient"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// registerMetrics makes sure that the shared metrics register once in the process.
var registerMetrics sync.Once

// registerSharedMetrics adds the metrics of the packages that the controller-manager also uses to /metrics, once.
func registerSharedMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.RawMustRegister(ruleset.Metrics()...)
	})
}
