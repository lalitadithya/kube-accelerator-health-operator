package conformance

import (
	"time"

	"k8s.io/apiserver/pkg/storage/cacher/consistency"
	cachermetrics "k8s.io/apiserver/pkg/storage/cacher/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// consistencyMetric is the metric of the consistency checker of the watch cache: the checks of each resource, by
// their status.
const consistencyMetric = "apiserver_storage_consistency_checks_total"

// CheckCaches makes the consistency checker of each new watch cache compare the cache with its store each period. A
// mismatch panics, as with KUBE_WATCHCACHE_CONSISTENCY_CHECKER=true, so it stops the tests. CheckCaches returns a
// function that sets the values before it again. The checker of a cache reads them at its start and at a mismatch, so
// call both functions when no cache runs. The gate DetectCacheInconsistency starts the checkers. The checks count in
// the metric of the checker: see ConsistencyChecks.
// Kubernetes: test/integration/metrics/metrics_test.go: overrideConsistencyCheckerTimings
func CheckCaches(period time.Duration) (restore func()) {
	cachermetrics.Register()

	checkPeriod, panicOnMismatch := consistency.CheckPeriod, consistency.PanicOnCacheInconsistency
	consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = period, true

	return func() {
		consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = checkPeriod, panicOnMismatch
	}
}

// ConsistencyChecks returns the number of the checks of the consistency checkers of the watch caches of a resource,
// by their status. The count starts with the process. The status is success, or error when the checker could not
// compare. A mismatch panics after CheckCaches, so no check has the status failure.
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
