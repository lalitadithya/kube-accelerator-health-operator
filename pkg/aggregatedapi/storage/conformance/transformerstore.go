package conformance

import (
	"context"

	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
)

// transformerStore is the store of an env, for the tests that change its transformer.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: storeWithPrefixTransformer
type transformerStore struct {
	storage.Interface

	// driver runs the transformer of a test on the entries of each range.
	driver *countingDriver
}

// UpdatePrefixTransformer implements storagetesting.InterfaceWithPrefixTransformer, from a transformer with no prefix.
func (s transformerStore) UpdatePrefixTransformer(modifier storagetesting.PrefixTransformerModifier) func() {
	transformer := modifier(storagetesting.NewPrefixTransformer(nil, false))

	return s.driver.setHook(func(ctx context.Context, entries []mvcc.Entry) error {
		for _, entry := range entries {
			_, _, err := transformer.TransformFromStorage(ctx, entry.Value, value.DefaultContext(entry.Key))
			if err != nil {
				return err
			}
		}

		return nil
	})
}
