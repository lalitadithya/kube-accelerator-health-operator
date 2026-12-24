package conformance

import (
	"time"

	"k8s.io/apiserver/pkg/storage/cacher/consistency"
)

// CheckCaches makes each new consistency checker of a watch cache check each period, and panic at a mismatch.
// Kubernetes: test/integration/metrics/metrics_test.go: overrideConsistencyCheckerTimings
func CheckCaches(period time.Duration) (restore func()) {
	previousPeriod := consistency.CheckPeriod
	previousPanic := consistency.PanicOnCacheInconsistency

	consistency.CheckPeriod = period
	consistency.PanicOnCacheInconsistency = true

	return func() {
		consistency.CheckPeriod = previousPeriod
		consistency.PanicOnCacheInconsistency = previousPanic
	}
}
