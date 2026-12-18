package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/tools/cache"
	"k8s.io/component-base/featuregate"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
)

const (
	// readyTimeout is the longest wait for a new cache.
	readyTimeout = 30 * time.Second

	// dispatcherStart is the time after which the dispatcher of a ready cacher serves its queue of events.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher.go: Cacher.dispatchEvents
	dispatcherStart = 50 * time.Millisecond
)

// cacheEnv is the storage of one test through the watch cache: a cacher and its delegator over the store of an env.
type cacheEnv struct {
	*env

	cacher    *cacherstorage.Cacher
	delegator *cacherstorage.CacheDelegator
}

// cacheSetup holds the options of the cacher of a test, as the tests of the cacher have them.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: setupOptions
type cacheSetup struct {
	keyFunc      func(runtime.Object) (string, error)
	indexerFuncs storage.IndexerFuncs
	indexers     cache.Indexers
}

// cacheOption changes the options of the cacher of a test.
type cacheOption func(*cacheSetup)

// clusterScoped gives the cacher the keys of a cluster-scoped resource.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: withClusterScopedKeyFunc
func clusterScoped(setup *cacheSetup) {
	setup.keyFunc = func(obj runtime.Object) (string, error) {
		return storage.NoNamespaceKeyFunc(resourcePrefix, obj)
	}
}

// nodeNameAndNamespaceIndex gives the cacher the trigger and the indexes of the Pods of the kube-apiserver.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: withNodeNameAndNamespaceIndex
func nodeNameAndNamespaceIndex(setup *cacheSetup) {
	setup.indexerFuncs = storage.IndexerFuncs{
		"spec.nodeName": func(obj runtime.Object) string {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return ""
			}

			return pod.Spec.NodeName
		},
	}
	setup.indexers = cache.Indexers{
		"f:spec.nodeName": func(obj any) ([]string, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			return []string{pod.Spec.NodeName}, nil
		},
		"f:metadata.namespace": func(obj any) ([]string, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			return []string{pod.Namespace}, nil
		},
	}
}

// newCacheEnv returns the env of a test through the watch cache, and waits until the cache is ready.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: testSetupWithEtcdServer
func newCacheEnv(t *testing.T, options Options, cacheOptions ...cacheOption) *cacheEnv {
	t.Helper()

	setup := &cacheSetup{keyFunc: func(obj runtime.Object) (string, error) {
		return storage.NamespaceKeyFunc(resourcePrefix, obj)
	}}
	for _, option := range cacheOptions {
		option(setup)
	}

	c := &cacheEnv{env: newEnv(t, options)}

	cacher, err := cacherstorage.NewCacherFromConfig(cacherstorage.Config{
		Storage:             c.store,
		Versioner:           storage.APIObjectVersioner{},
		GroupResource:       schema.GroupResource{Resource: "pods"},
		EventsHistoryWindow: cacherstorage.DefaultEventFreshDuration,
		ResourcePrefix:      resourcePrefix,
		KeyFunc:             setup.keyFunc,
		GetAttrsFunc:        getPodAttrs,
		NewFunc:             func() runtime.Object { return &example.Pod{} },
		NewListFunc:         func() runtime.Object { return &example.PodList{} },
		IndexerFuncs:        setup.indexerFuncs,
		Indexers:            &setup.indexers,
		Codec:               codec,
	})
	if err != nil {
		t.Fatalf("failed to create the cacher: %v", err)
	}

	c.cacher, c.delegator = cacher, cacherstorage.NewCacheDelegator(cacher, c.store)

	t.Cleanup(func() {
		c.delegator.Stop()
		c.cacher.Stop()
	})

	ctx, cancel := context.WithTimeout(t.Context(), readyTimeout)
	defer cancel()

	// The tests expect a cache that serves the reads at once.
	if err := cacher.Wait(ctx); err != nil {
		t.Fatalf("the cache did not get ready: %v", err)
	}

	// After the cache gets ready, the dispatcher of the cacher can wait up to 10 ms before it serves its queue of 100
	// events. Each write adds two events to the queue. A stop of the cacher in that time never ends when the queue is
	// full. The dispatcher stops, and the reflector waits for a free place in the queue. The writes of the tests are
	// fast, so the tests start after that time.
	time.Sleep(dispatcherStart)

	return c
}

// noCalls is a CallsValidation that checks nothing: the cacher sends the pages of a list to the store.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: checkStorageCalls
func noCalls(*testing.T, uint64, uint64) {}

// getPodAttrs returns the labels and the fields of a Pod for the selectors of the cacher.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: GetPodAttrs
func getPodAttrs(obj runtime.Object) (labels.Set, fields.Set, error) {
	pod, ok := obj.(*example.Pod)
	if !ok {
		return nil, nil, fmt.Errorf("not a Pod: %T", obj)
	}

	return pod.Labels, fields.Set{
		"spec.nodeName":      pod.Spec.NodeName,
		"spec.restartPolicy": string(pod.Spec.RestartPolicy),
		"status.phase":       string(pod.Status.Phase),
		"metadata.name":      pod.Name,
		"metadata.namespace": pod.Namespace,
	}, nil
}

// cacheEntry is a conformance test of k8s.io/apiserver through the watch cache.
type cacheEntry struct {
	// name is the name of the function of the test, and of its variant.
	name string

	// gates are the feature gates of the test.
	gates map[featuregate.Feature]bool

	// options are the options of the cacher of the test.
	options []cacheOption

	run func(ctx context.Context, t *testing.T, c *cacheEnv)
}

// describeCacher adds a table. Each entry runs one conformance test through the watch cache over a new store, with
// the arguments that the tests of the cacher give it. As describeConformance, it runs the test as a subtest of the
// suite. The gate DetectCacheInconsistency is off, as in the apiserver.
func describeCacher(options Options) {
	tableEntries := make([]ginkgo.TableEntry, 0, len(cacheEntries))
	for _, e := range cacheEntries {
		tableEntries = append(tableEntries, ginkgo.Entry(e.name, e))
	}

	ginkgo.DescribeTable("passes the conformance tests of the storage of k8s.io/apiserver through the watch cache",
		func(e cacheEntry) {
			test := func(t *testing.T) {
				featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate,
					features.DetectCacheInconsistency, false)

				for gate, enabled := range e.gates {
					featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, gate, enabled)
				}

				e.run(t.Context(), t, newCacheEnv(t, options, e.options...))
			}

			passed := options.Suite().Run(options.Name, func(t *testing.T) { t.Run(e.name, test) })

			gomega.Expect(passed).To(gomega.BeTrue(), "the conformance test %q failed: see the log of the subtest",
				e.name)
		},
		tableEntries)
}

// snapshots sets the gate ListFromCacheSnapshot, which lets the cache serve the lists at an earlier revision.
func snapshots(enabled bool) map[featuregate.Feature]bool {
	return map[featuregate.Feature]bool{features.ListFromCacheSnapshot: enabled}
}

// cacheEntries are the conformance tests that the tests of the cacher run, with their arguments. The parts with a codec
// that fails, or with the internal state of the cacher, are not here. RunTestWatchFromZero gets no compaction, because
// the store compacts nothing. RunTestConsistentList gets consistentReadsSupported false, because the feature checker
// of k8s.io/apiserver does not know the store. The other tests need:
//
//   - a TTL: RunTestCreateWithTTL, RunTestGuaranteedUpdateWithTTL.
//   - history: RunTestCompactRevision.
//   - an unsafe delete: RunTestDeleteWithConflictAndMissingExpectedTransformOrDecodeError,
//     RunTestDeleteExpectedTransformOrDecodeError.
//   - a list at an older revision that the cache does not keep: RunTestList, RunTestListPaging,
//     RunTestGetListNonRecursive.
//   - a watch-list: RunWatchSemantics, RunWatchSemanticInitialEventsExtended, RunWatchListMatchSingle.
//
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go
var cacheEntries = []cacheEntry{
	{name: "RunTestCreate", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestCreate(ctx, t, c.delegator, c.keyValidation())
	}},
	{name: "RunTestCreateWithKeyExist", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestCreateWithKeyExist(ctx, t, c.delegator)
	}},
	{name: "RunTestGet", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestGet(ctx, t, noTTL{Interface: c.delegator})
	}},
	{name: "RunTestUnconditionalDelete", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestUnconditionalDelete(ctx, t, c.delegator)
	}},
	{name: "RunTestConditionalDelete", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestConditionalDelete(ctx, t, c.delegator)
	}},
	{name: "RunTestDeleteWithSuggestion", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDeleteWithSuggestion(ctx, t, c.delegator)
	}},
	{name: "RunTestDeleteWithSuggestionAndConflict", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, c.delegator)
	}},
	{name: "RunTestDeleteWithSuggestionOfDeletedObject", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, c.delegator)
	}},
	{name: "RunTestValidateDeletionWithSuggestion", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, c.delegator)
	}},
	{name: "RunTestValidateDeletionWithOnlySuggestionValid", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, c.delegator)
	}},
	{name: "RunTestDeleteWithConflict", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDeleteWithConflict(ctx, t, c.delegator)
	}},
	{name: "RunTestPreconditionalDeleteWithSuggestion", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, c.delegator)
	}},
	{name: "RunTestPreconditionalDeleteWithOnlySuggestionPass", run: func(ctx context.Context, t *testing.T,
		c *cacheEnv) {
		storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, c.delegator)
	}},
	{name: "RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError",
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError(ctx, t, c.delegator)
		}},
	{name: "RunTestConsistentList with ListFromCacheSnapshot", gates: snapshots(true),
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestConsistentList(ctx, t, c.delegator, c.increaseRV("increase-rv"), true, false, true)
		}},
	{name: "RunTestConsistentList without ListFromCacheSnapshot", gates: snapshots(false),
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestConsistentList(ctx, t, c.delegator, c.increaseRV("increase-rv"), true, false, false)
		}},
	{name: "RunTestGetListRecursivePrefix", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestGetListRecursivePrefix(ctx, t, c.delegator)
	}},
	{name: "RunTestListContinuation", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestListContinuation(ctx, t, c.delegator, noCalls)
	}},
	{name: "RunTestListPaginationRareObject", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestListPaginationRareObject(ctx, t, c.delegator, noCalls)
	}},
	{name: "RunTestListContinuationWithFilter", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestListContinuationWithFilter(ctx, t, c.delegator, noCalls)
	}},
	{name: "RunTestNamespaceScopedList", options: []cacheOption{nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestNamespaceScopedList(ctx, t, c.delegator)
		}},
	{name: "RunTestGuaranteedUpdateWithConflict", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, c.delegator)
	}},
	{name: "RunTestGuaranteedUpdateWithSuggestionAndConflict", run: func(ctx context.Context, t *testing.T,
		c *cacheEnv) {
		storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, c.delegator)
	}},
	{name: "RunTestStats", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestStats(ctx, t, c.delegator, codec, storagetesting.NewPrefixTransformer(nil, false), false)
	}},
	{name: "RunTestKeySchema", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestKeySchema(ctx, t, c.delegator)
	}},
	{name: "RunTestWatch", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatch(ctx, t, c.delegator)
	}},
	{name: "RunTestWatchFromZero", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatchFromZero(ctx, t, c.delegator, nil)
	}},
	{name: "RunTestDeleteTriggerWatch", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDeleteTriggerWatch(ctx, t, c.delegator)
	}},
	{name: "RunTestWatchFromNonZero", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatchFromNonZero(ctx, t, c.delegator)
	}},
	{name: "RunTestDelayedWatchDelivery", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestDelayedWatchDelivery(ctx, t, c.delegator)
	}},
	{name: "RunTestWatcherTimeout", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatcherTimeout(ctx, t, c.delegator)
	}},
	{name: "RunTestWatchDeleteEventObjectHaveLatestRV", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, c.delegator)
	}},
	{name: "RunTestWatchInitializationSignal", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatchInitializationSignal(ctx, t, c.delegator)
	}},
	{name: "RunTestClusterScopedWatch", options: []cacheOption{clusterScoped, nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestClusterScopedWatch(ctx, t, c.delegator)
		}},
	{name: "RunTestNamespaceScopedWatch", options: []cacheOption{nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestNamespaceScopedWatch(ctx, t, c.delegator)
		}},
	{name: "RunTestWatchDispatchBookmarkEvents", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, c.delegator, true)
	}},
	{name: "RunTestOptionalWatchBookmarksWithCorrectResourceVersion", run: func(ctx context.Context, t *testing.T,
		c *cacheEnv) {
		storagetesting.RunTestOptionalWatchBookmarksWithCorrectResourceVersion(ctx, t, c.delegator)
	}},
	{name: "RunSendInitialEventsBackwardCompatibility", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunSendInitialEventsBackwardCompatibility(ctx, t, c.delegator)
	}},
}
