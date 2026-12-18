package mvcc

import (
	"sync"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
)

// WithWatchCache returns a generic.StorageDecorator that serves the storage of decorator through the watch cache of
// k8s.io/apiserver, as for etcd3. The decorator must give a Store of this package. The cache lists the
// store, and then watches it from the revision of the list. The store serves the writes, the consistent reads and the
// lists that the cache cannot serve. The destroy function stops the delegator, the cacher, then the store.
//
// The cache serves the streamed lists and the consistent reads only when the feature checker of k8s.io/apiserver
// reports RequestWatchProgress. With no etcd in the process, the checker reports false: the apiserver changes the
// checker for its stores before it builds the caches.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/registry/generic/registry/storage_factory.go: StorageWithCacher
func WithWatchCache(decorator generic.StorageDecorator) generic.StorageDecorator {
	return func(config *storagebackend.ConfigForResource, resourcePrefix string,
		keyFunc func(runtime.Object) (string, error), newFunc, newListFunc func() runtime.Object,
		getAttrsFunc storage.AttrFunc, triggerFuncs storage.IndexerFuncs, indexers *cache.Indexers) (
		storage.Interface, factory.DestroyFunc, error) {
		s, destroy, err := decorator(config, resourcePrefix, keyFunc, newFunc, newListFunc, getAttrsFunc, triggerFuncs,
			indexers)
		if err != nil {
			return s, destroy, err
		}

		cacher, err := cacherstorage.NewCacherFromConfig(cacherstorage.Config{
			Storage:             s,
			Versioner:           storage.APIObjectVersioner{},
			GroupResource:       config.GroupResource,
			EventsHistoryWindow: config.EventsHistoryWindow,
			ResourcePrefix:      resourcePrefix,
			KeyFunc:             keyFunc,
			NewFunc:             newFunc,
			NewListFunc:         newListFunc,
			GetAttrsFunc:        getAttrsFunc,
			IndexerFuncs:        triggerFuncs,
			Indexers:            indexers,
			Codec:               config.Codec,
		})
		if err != nil {
			// Unlike etcd3, the decorator closes the store that it cannot use.
			destroy()

			return nil, func() {}, err
		}

		delegator := cacherstorage.NewCacheDelegator(cacher, s)

		var once sync.Once

		return delegator, func() {
			once.Do(func() {
				delegator.Stop()
				cacher.Stop()
				destroy()
			})
		}, nil
	}
}
