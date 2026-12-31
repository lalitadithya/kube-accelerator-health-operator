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
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// NewDecorator returns a generic.StorageDecorator of a Store of storageName for each resource, over a driver of open.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go: newETCD3Storage
func NewDecorator(
	storageName string,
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
		if config.Transformer != nil {
			return nil, nil, fmt.Errorf("the storage of %s does not support a value transformer", config.GroupResource)
		}

		opened, err := open(config, resourcePrefix)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to open the driver of %s: %w", config.GroupResource, err)
		}

		driver := instrument(opened, config.GroupResource)
		estimator, _ := opened.(Estimator)

		store, err := New(driver, Config{
			Codec:          config.Codec,
			ResourcePrefix: resourcePrefix,
			GroupResource:  config.GroupResource,
			Storage:        storageName,
			Estimator:      estimator,
		})
		if err != nil {
			createErr := fmt.Errorf("failed to create the store of %s: %w", config.GroupResource, err)

			return nil, nil, errors.Join(createErr, driver.Close())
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

// Immutable returns a generic.StorageDecorator over decorator for a resource whose objects never change.
func Immutable(decorator generic.StorageDecorator) generic.StorageDecorator {
	return func(
		config *storagebackend.ConfigForResource,
		resourcePrefix string,
		keyFunc func(runtime.Object) (string, error),
		newFunc func() runtime.Object,
		newListFunc func() runtime.Object,
		getAttrsFunc storage.AttrFunc,
		triggerFuncs storage.IndexerFuncs,
		indexers *toolscache.Indexers,
	) (storage.Interface, factory.DestroyFunc, error) {
		created, destroy, err := decorator(
			config,
			resourcePrefix,
			keyFunc,
			newFunc,
			newListFunc,
			getAttrsFunc,
			triggerFuncs,
			indexers,
		)
		if err != nil {
			return created, destroy, fmt.Errorf("failed to create the storage of an immutable resource: %w", err)
		}

		store, isStore := created.(*Store)
		if !isStore {
			destroy()

			return nil, func() {}, fmt.Errorf("the storage of %s is a %T, not a Store", config.GroupResource, created)
		}

		store.immutable = true

		return store, destroy, nil
	}
}
