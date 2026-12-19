package conformance

import (
	"k8s.io/apiserver/pkg/storage"
	etcdfeature "k8s.io/apiserver/pkg/storage/feature"
)

// storeFeatures is the feature checker of the apiserver: see useStoreFeatures in pkg/apiserver/server/features.go. It
// reports RequestWatchProgress, so the watch cache serves the consistent reads and the streamed lists. The checker of
// k8s.io/apiserver asks the etcd clients of the process, so with no etcd it reports false.
type storeFeatures struct {
	etcdfeature.FeatureSupportChecker
}

// Supports implements etcdfeature.FeatureSupportChecker.
func (f storeFeatures) Supports(feature storage.Feature) bool {
	return feature == storage.RequestWatchProgress || f.FeatureSupportChecker.Supports(feature)
}

// UseStoreFeatures sets the feature checker of k8s.io/apiserver to the checker of the apiserver, and returns a
// function that sets the checker before it again. The caches read the checker at each request, so call both functions
// when no request runs.
func UseStoreFeatures() (restore func()) {
	checker := etcdfeature.DefaultFeatureSupportChecker
	etcdfeature.DefaultFeatureSupportChecker = storeFeatures{checker}

	return func() { etcdfeature.DefaultFeatureSupportChecker = checker }
}
