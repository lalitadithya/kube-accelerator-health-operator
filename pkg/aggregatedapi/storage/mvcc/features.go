package mvcc

import (
	"k8s.io/apiserver/pkg/storage"
	etcdfeature "k8s.io/apiserver/pkg/storage/feature"
)

// storeFeatures is the feature checker of a process with the stores of mvcc: it supports RequestWatchProgress.
type storeFeatures struct {
	etcdfeature.FeatureSupportChecker
}

// Supports reports true for RequestWatchProgress. For each other feature, it gives the answer of the embedded checker.
func (f storeFeatures) Supports(feature storage.Feature) bool {
	return feature == storage.RequestWatchProgress || f.FeatureSupportChecker.Supports(feature)
}

// UseStoreFeatures makes the feature checker of k8s.io/apiserver report RequestWatchProgress, and returns the restore.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher.go: Cacher.Watch
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator/interface.go: ConsistentReadSupported
func UseStoreFeatures() (restore func()) {
	checker := etcdfeature.DefaultFeatureSupportChecker
	etcdfeature.DefaultFeatureSupportChecker = storeFeatures{checker}

	return func() { etcdfeature.DefaultFeatureSupportChecker = checker }
}
