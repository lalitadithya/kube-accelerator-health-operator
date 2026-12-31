package mvcc

import (
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// NewDecorator returns a generic.StorageDecorator of a Store of storageName over a driver of open, immutable or not.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go: newETCD3Storage
func NewDecorator(
	storageName string,
	immutable bool,
	open func(config *storagebackend.ConfigForResource, resourcePrefix string) (Driver, error),
) generic.StorageDecorator {
	return func(
		config *storagebackend.ConfigForResource,
		resourcePrefix string,
		_ func(runtime.Object) (string, error),
		_ func() runtime.Object,
		_ func() runtime.Object,
		_ storage.AttrFunc,
		_ storage.IndexerFuncs,
		_ *toolscache.Indexers,
	) (storage.Interface, factory.DestroyFunc, error) {
		opened, err := open(config, resourcePrefix)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to open the driver of %s: %w", config.GroupResource, err)
		}

		driver := instrument(opened, config.GroupResource)
		estimator, _ := opened.(Estimator)

		store := New(driver, Config{
			Codec:          config.Codec,
			ResourcePrefix: resourcePrefix,
			GroupResource:  config.GroupResource,
			Storage:        storageName,
			Immutable:      immutable,
			Estimator:      estimator,
		})

		destroy := func() {
			store.Close()

			if err := driver.Close(); err != nil {
				klog.ErrorS(err, "Failed to close the storage", "resource", config.GroupResource)
			}
		}

		return store, destroy, nil
	}
}
