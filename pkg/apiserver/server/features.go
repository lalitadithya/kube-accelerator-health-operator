package server

import (
	"sync"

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

// useStoreFeatures makes the feature checker of k8s.io/apiserver report RequestWatchProgress, once in the process.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher.go: Cacher.Watch
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator/interface.go: ConsistentReadSupported
var useStoreFeatures = sync.OnceFunc(func() {
	etcdfeature.DefaultFeatureSupportChecker = storeFeatures{etcdfeature.DefaultFeatureSupportChecker}
})
