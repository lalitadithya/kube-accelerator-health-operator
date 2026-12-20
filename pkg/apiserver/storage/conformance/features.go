package conformance

import (
	"k8s.io/apiserver/pkg/storage"
	etcdfeature "k8s.io/apiserver/pkg/storage/feature"
)

// storeFeatures is the feature checker of the apiserver, which also reports RequestWatchProgress.
type storeFeatures struct {
	etcdfeature.FeatureSupportChecker
}

// Supports implements etcdfeature.FeatureSupportChecker.
func (f storeFeatures) Supports(feature storage.Feature) bool {
	return feature == storage.RequestWatchProgress || f.FeatureSupportChecker.Supports(feature)
}

// UseStoreFeatures sets the feature checker of k8s.io/apiserver to storeFeatures, and returns a function to restore it.
func UseStoreFeatures() (restore func()) {
	checker := etcdfeature.DefaultFeatureSupportChecker
	etcdfeature.DefaultFeatureSupportChecker = storeFeatures{checker}

	return func() { etcdfeature.DefaultFeatureSupportChecker = checker }
}
