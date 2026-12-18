package server

import (
	"sync"

	"k8s.io/apiserver/pkg/storage"
	etcdfeature "k8s.io/apiserver/pkg/storage/feature"
)

// storeFeatures is the feature checker of the process with the stores of mvcc. It reports RequestWatchProgress as
// supported, and asks the checker of k8s.io/apiserver for each other feature. The interface has a method with a
// parameter type that its package does not export, so storeFeatures embeds that checker.
type storeFeatures struct {
	etcdfeature.FeatureSupportChecker
}

// Supports reports true for RequestWatchProgress. For each other feature, it gives the answer of the embedded checker.
func (f storeFeatures) Supports(feature storage.Feature) bool {
	return feature == storage.RequestWatchProgress || f.FeatureSupportChecker.Supports(feature)
}

// useStoreFeatures makes the feature checker of k8s.io/apiserver report RequestWatchProgress, once in the process. The
// caches read the checker at each request, so call it before they start.
//
// The watch cache serves a streamed list (a watch with sendInitialEvents) and a consistent read only when the checker
// reports RequestWatchProgress. The checker asks the etcd clients of the process, so with no etcd it reports false.
// Then client-go lists in place of the streamed list. The stores of mvcc support the feature:
//
//   - The process has no etcd storage, so the answer is for the stores of mvcc only.
//   - Each resource has its own dense revisions, and each revision comes to the cache as an event. Thus the cache gets
//     to each revision with no progress notification, and the empty Store.RequestWatchProgress is sufficient. This
//     needs each write of the store to be a key of its cache, as in the apiserver. After a write outside the prefix
//     of the cache, a consistent read waits 3 seconds, and then reads the store.
//   - Store.GetCurrentResourceVersion reads the counter, so the cache waits for the last write.
//
// A consistent list of the Incidents then comes from the cache after the cache gets to the current revision. After 3
// seconds, it comes from the store: ConsistentListFromCacheSkipTimeoutFallback is off. The IncidentReports have no
// cache, so their reads do not change. The reflector of the cache still lists its store, and then watches it: see
// Store.IsWatchListSemanticsUnSupported.
//
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher.go: Cacher.Watch
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/delegator/interface.go: ConsistentReadSupported
var useStoreFeatures = sync.OnceFunc(func() {
	etcdfeature.DefaultFeatureSupportChecker = storeFeatures{etcdfeature.DefaultFeatureSupportChecker}
})
