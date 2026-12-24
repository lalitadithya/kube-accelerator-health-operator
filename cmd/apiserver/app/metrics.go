package app

import (
	"sync"

	"k8s.io/component-base/metrics/legacyregistry"
	_ "k8s.io/component-base/metrics/prometheus/restclient"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// registerOnce makes sure that the metrics register once in the process.
var registerOnce sync.Once

// registerMetrics adds to /metrics, once, the build, the shared metrics, and the metrics of the storage and the limits.
func registerMetrics() {
	registerOnce.Do(func() {
		legacyregistry.RawMustRegister(ruleset.Metrics()...)
		legacyregistry.RawMustRegister(productversion.BuildInfo())
		grpcratelimit.RegisterMetrics()
		mongodb.RegisterMetrics()
		postgresql.RegisterMetrics()
		mvcc.RegisterMetrics()
	})
}
