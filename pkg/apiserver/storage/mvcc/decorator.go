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

// NewDecorator returns a generic.StorageDecorator. A generic registry with its RESTOptions keeps each resource in a
// Store over a new driver of open. Its destroy function closes the store, then the driver.
//
// The drivers store the bytes of the codec as they are. Encryption at rest is a feature of the database or of the
// volume. Examples are MongoDB Enterprise or Atlas, Percona Server for MongoDB, or an encrypted disk. The decorator
// refuses a value transformer, for example the encryption at rest of k8s.io/apiserver. Thus the store never keeps in
// plain form a value that a transformer must encrypt.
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

		// Each request of the driver gets the metrics of the storage.
		driver := instrument(opened, config.GroupResource)

		store, err := New(driver, Config{Codec: config.Codec, NewFunc: newFunc, ResourcePrefix: resourcePrefix,
			GroupResource: config.GroupResource})
		if err != nil {
			return nil, nil, errors.Join(err, driver.Close())
		}

		// A registry calls the destroy function of a storage once for each of its subresources too.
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
