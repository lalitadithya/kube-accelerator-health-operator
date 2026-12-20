package conformance

import (
	"time"

	"k8s.io/apiserver/pkg/storage/cacher/consistency"
	cachermetrics "k8s.io/apiserver/pkg/storage/cacher/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// consistencyMetric is the metric of the consistency checker of the watch cache: its checks by resource and status.
const consistencyMetric = "apiserver_storage_consistency_checks_total"

// CheckCaches makes each new consistency checker of a watch cache check each period, and panic at a mismatch.
// Kubernetes: test/integration/metrics/metrics_test.go: overrideConsistencyCheckerTimings
func CheckCaches(period time.Duration) (restore func()) {
	cachermetrics.Register()

	checkPeriod, panicOnMismatch := consistency.CheckPeriod, consistency.PanicOnCacheInconsistency
	consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = period, true

	return func() {
		consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = checkPeriod, panicOnMismatch
	}
}

// ConsistencyChecks returns the number of the checks of the watch caches of a resource since the start, by status.
// Kubernetes: test/integration/metrics/metrics_test.go: parseConsistencyCheckMetric
func ConsistencyChecks(resource string) (map[string]int, error) {
	families, err := legacyregistry.DefaultGatherer.Gather()
	if err != nil {
		return nil, err
	}

	counts := map[string]int{}

	for _, family := range families {
		if family.GetName() != consistencyMetric {
			continue
		}

		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}

			if labels["resource"] == resource {
				counts[labels["status"]] += int(metric.GetCounter().GetValue())
			}
		}
	}

	return counts, nil
}
