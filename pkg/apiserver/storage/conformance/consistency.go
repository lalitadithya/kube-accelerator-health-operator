package conformance

import (
	"time"

	"k8s.io/apiserver/pkg/storage/cacher/consistency"
)

// CheckCaches makes each new consistency checker of a watch cache check each period, and panic at a mismatch.
// Kubernetes: test/integration/metrics/metrics_test.go: overrideConsistencyCheckerTimings
func CheckCaches(period time.Duration) (restore func()) {
	checkPeriod, panicOnMismatch := consistency.CheckPeriod, consistency.PanicOnCacheInconsistency
	consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = period, true

	return func() {
		consistency.CheckPeriod, consistency.PanicOnCacheInconsistency = checkPeriod, panicOnMismatch
	}
}
