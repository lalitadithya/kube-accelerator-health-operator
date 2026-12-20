package mvcc

import (
	"errors"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/apiserver/pkg/storage/storagebackend/factory"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// NewDecorator returns a generic.StorageDecorator that keeps each resource in a Store over a new driver of open.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go: newETCD3Storage
func NewDecorator(open func() (Driver, error)) generic.StorageDecorator {
	return func(config *storagebackend.ConfigForResource, resourcePrefix string, _ func(runtime.Object) (string, error),
		newFunc, _ func() runtime.Object, _ storage.AttrFunc, _ storage.IndexerFuncs, _ *cache.Indexers) (
		storage.Interface, factory.DestroyFunc, error) {
		if config.Transformer != nil {
			return nil, nil, fmt.Errorf("the storage of %s has a value transformer, but it keeps the values as the "+
				"codec encodes them: use the encryption at rest of the database or of the volume", config.GroupResource)
		}

		opened, err := open()
		if err != nil {
			return nil, nil, err
		}

		driver := instrument(opened, config.GroupResource)

		store, err := New(driver, Config{Codec: config.Codec, NewFunc: newFunc, ResourcePrefix: resourcePrefix,
			GroupResource: config.GroupResource})
		if err != nil {
			return nil, nil, errors.Join(err, driver.Close())
		}

		var once sync.Once

		destroy := func() {
			once.Do(func() {
				store.Close()

				if err := driver.Close(); err != nil {
					klog.ErrorS(err, "Failed to close the storage", "resource", config.GroupResource)
				}
			})
		}

		return store, destroy, nil
	}
}
