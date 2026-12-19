package conformance

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"
	"k8s.io/apiserver/pkg/storage/cacher/consistency"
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

	// checkPeriod is the time between two consistency checks of a cache of a test: see CheckCaches.
	checkPeriod = 100 * time.Millisecond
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
		GroupResource:       pods,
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

	// watchList tells that the test needs streamed lists, so it runs only with the feature checker of the apiserver.
	watchList bool

	// skip is the reason why the test skips a part, or empty for a test that must not skip.
	skip string

	// noCheck is the reason why the consistency checker of the cache does not check each checkPeriod in the test, or
	// empty. The gate DetectCacheInconsistency still starts the checker.
	noCheck string

	run func(ctx context.Context, t *testing.T, c *cacheEnv)
}

// describeCacher adds a table. Each entry runs one conformance test through the watch cache over a new store, with
// the arguments that the tests of the cacher give it. As describeConformance, it runs the test as a subtest of the
// suite. With StoreFeatures, the table runs in an ordered container that sets the feature checker of the apiserver
// for its specs only.
//
// The gate DetectCacheInconsistency is on, as in the apiserver: each delegator starts and stops its consistency
// checker. The checker compares the cache with the store each checkPeriod. A mismatch panics (see CheckCaches), so it
// stops the suite at any time of a test. Two tests cannot use it: see keyOfOtherName. The entry consistency.Checker
// runs a check itself, and waits for a check of the checker. No upstream function of the table needs the gate off.
func describeCacher(options Options) {
	tableEntries := make([]ginkgo.TableEntry, 0, len(cacheEntries))

	for _, e := range cacheEntries {
		if !e.watchList || options.StoreFeatures {
			tableEntries = append(tableEntries, ginkgo.Entry(e.name, e))
		}
	}

	table := func() {
		ginkgo.DescribeTable("passes the conformance tests of the storage of k8s.io/apiserver through the watch cache",
			func(e cacheEntry) {
				skipped := false

				test := func(t *testing.T) {
					t.Cleanup(func() { skipped = t.Skipped() })

					featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate,
						features.DetectCacheInconsistency, true)

					if e.noCheck == "" {
						t.Cleanup(CheckCaches(checkPeriod))
					}

					for gate, enabled := range e.gates {
						featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, gate, enabled)
					}

					e.run(t.Context(), t, newCacheEnv(t, options, e.options...))
				}

				passed := options.Suite().Run(options.Name, func(t *testing.T) { t.Run(e.name, test) })

				gomega.Expect(passed).To(gomega.BeTrue(), "the conformance test %q failed: see the log of the subtest",
					e.name)
				checkSkip(e.name, skipped, e.skip)
			},
			tableEntries)
	}

	if !options.StoreFeatures {
		table()

		return
	}

	ginkgo.Describe("with the feature checker of the apiserver", ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
		ginkgo.BeforeAll(func() {
			ginkgo.DeferCleanup(UseStoreFeatures())
		})

		table()
	})
}

// cacheCreate waits after each create until the watch cache has the object. The tests of the cacher do this for the
// tests of the streamed lists.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: createWrapper
type cacheCreate struct {
	*cacherstorage.CacheDelegator
}

// Create implements storage.Interface.
func (c cacheCreate) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	if err := c.CacheDelegator.Create(ctx, key, obj, out, ttl); err != nil {
		return err
	}

	return wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, wait.ForeverTestTimeout, true,
		func(ctx context.Context) (bool, error) {
			current := &example.Pod{}

			err := c.Get(ctx, key, storage.GetOptions{ResourceVersion: "0"}, current)

			switch {
			case storage.IsNotFound(err):
				return false, nil
			case err != nil:
				return false, err
			default:
				return apiequality.Semantic.DeepEqual(current, out), nil
			}
		})
}

// checkDigests writes Pods through the watch cache: creates, an update and a delete. When the cache has the last
// write, the consistency checker of the cache compares the cache with the store at the revision of the cache. The gate
// DetectCacheInconsistency does the same in an apiserver. Then the spec waits until the checker of the delegator has
// passed a check after the writes: it runs each checkPeriod, and a mismatch panics.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/consistency/checker.go: Checker.check
func checkDigests(ctx context.Context, t *testing.T, c *cacheEnv) {
	t.Helper()

	last := writePods(ctx, t, c)

	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, wait.ForeverTestTimeout, true,
		func(ctx context.Context) (bool, error) {
			list := &example.PodList{}
			err := c.cacher.GetList(ctx, resourcePrefix, storage.ListOptions{ResourceVersion: "0", Recursive: true,
				Predicate: storage.Everything}, list)

			return err == nil && list.ResourceVersion == last, err
		}); err != nil {
		t.Fatalf("the cache did not get the revision %s: %v", last, err)
	}

	digests, err := consistency.NewChecker(resourcePrefix, pods, func() runtime.Object { return &example.PodList{} },
		c.cacher, c.store).CalculateDigests(ctx)
	if err != nil {
		t.Fatalf("CalculateDigests failed: %v", err)
	}

	if digests.CacheDigest != digests.EtcdDigest || digests.DiffDetail != nil {
		t.Fatalf("the cache differs from the store at the revision %s: %+v", digests.ResourceVersion, digests)
	}

	before, err := ConsistencyChecks(pods.Resource)
	if err != nil {
		t.Fatalf("failed to read the consistency checks: %v", err)
	}

	if err := wait.PollUntilContextTimeout(ctx, checkPeriod, wait.ForeverTestTimeout, false,
		func(context.Context) (bool, error) {
			checks, err := ConsistencyChecks(pods.Resource)

			return err == nil && checks["success"] > before["success"], err
		}); err != nil {
		t.Fatalf("the consistency checker of the delegator passed no check: %v", err)
	}
}

// writePods creates five Pods through the watch cache, updates one and deletes one. It returns the resourceVersion of
// the delete: the last write.
func writePods(ctx context.Context, t *testing.T, c *cacheEnv) string {
	t.Helper()

	for i := range 5 {
		pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("pod-%d", i)}}
		if err := c.delegator.Create(ctx, "/pods/ns/"+pod.Name, pod, &example.Pod{}, 0); err != nil {
			t.Fatalf("Create failed: %v", err)
		}
	}

	if err := c.delegator.GuaranteedUpdate(ctx, "/pods/ns/pod-0", &example.Pod{}, false, nil,
		storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
			pod, ok := obj.(*example.Pod)
			if !ok {
				return nil, fmt.Errorf("not a Pod: %T", obj)
			}

			pod.Labels = map[string]string{"updated": labelTrue}

			return pod, nil
		}), nil); err != nil {
		t.Fatalf("GuaranteedUpdate failed: %v", err)
	}

	deleted := &example.Pod{}
	if err := c.delegator.Delete(ctx, "/pods/ns/pod-1", deleted, nil, storage.ValidateAllObjectFunc, nil,
		storage.DeleteOptions{}); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	return deleted.ResourceVersion
}

// snapshots sets the gate ListFromCacheSnapshot, which lets the cache serve the lists at an earlier revision.
func snapshots(enabled bool) map[featuregate.Feature]bool {
	return map[featuregate.Feature]bool{features.ListFromCacheSnapshot: enabled}
}

// keyOfOtherName is the reason why the consistency checker does not check each checkPeriod in RunTestKeySchema and
// RunTestGuaranteedUpdate. Each test writes an object at a key that is not the key of its name: an object with no
// name at four keys, and the Pod test-ns/foo at /pods/non-existing. The cache keys each object by its name, so it
// differs from the store, and the checker panics. The registry of the apiserver writes each object at the key of its
// name.
const keyOfOtherName = "the test writes an object at a key that is not the key of its name"

// skipWatchFromZero is the reason why RunTestWatchFromZero skips its second half. The tests of the cacher give it a
// compaction of the history of the watch cache. That compaction needs the state that the cacher does not export. The
// half checks the watch cache, not the store.
const skipWatchFromZero = "no compaction of the history of the watch cache: it needs the unexported state of the cacher"

// cacheEntries are the conformance tests that the tests of the cacher run, with their arguments. The parts with a codec
// that fails, or with the internal state of the cacher, are not here. RunTestWatchFromZero gets no compaction: see
// skipWatchFromZero. RunTestConsistentList gets consistentReadsSupported false: the store sends no progress
// notification, so the cache never gets to the revision of a write outside its prefix. In the apiserver, each revision
// is an event of the cache. The tests of the streamed lists need the feature checker of the apiserver. The other tests
// need:
//
//   - a TTL: RunTestCreateWithTTL, RunTestGuaranteedUpdateWithTTL.
//   - history: RunTestCompactRevision, RunTestList.
//   - an unsafe delete: RunTestDeleteWithConflictAndMissingExpectedTransformOrDecodeError,
//     RunTestDeleteExpectedTransformOrDecodeError.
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
	{name: "RunTestGetListNonRecursive with ListFromCacheSnapshot", gates: snapshots(true),
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, c.increaseRV("increase-rv"), c.delegator)
		}},
	{name: "RunTestGetListNonRecursive without ListFromCacheSnapshot", gates: snapshots(false),
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, c.increaseRV("increase-rv"), c.delegator)
		}},
	{name: "RunTestGetListRecursivePrefix", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestGetListRecursivePrefix(ctx, t, c.delegator)
	}},
	// A snapshot of the cache, or the store at the time of the first page, serves the pages after the first one.
	{name: "RunTestListPaging", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestListPaging(ctx, t, c.delegator)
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
	// The tests of the cacher do not run it. Through the cache, each update gets the object of the cache as a
	// suggestion.
	{name: "RunTestGuaranteedUpdate", noCheck: keyOfOtherName, run: func(ctx context.Context, t *testing.T,
		c *cacheEnv) {
		storagetesting.RunTestGuaranteedUpdate(ctx, t, transformerStore{Interface: c.delegator, driver: c.driver},
			c.keyValidation())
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
	{name: "RunTestKeySchema", noCheck: keyOfOtherName, run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestKeySchema(ctx, t, c.delegator)
	}},
	{name: "RunTestWatch", run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunTestWatch(ctx, t, c.delegator)
	}},
	{name: "RunTestWatchFromZero", skip: skipWatchFromZero, run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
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
	{name: "RunWatchSemantics", watchList: true, run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunWatchSemantics(ctx, t, cacheCreate{c.delegator})
	}},
	{name: "RunWatchSemanticInitialEventsExtended", watchList: true,
		run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
			storagetesting.RunWatchSemanticInitialEventsExtended(ctx, t, cacheCreate{c.delegator})
		}},
	{name: "RunWatchListMatchSingle", watchList: true, run: func(ctx context.Context, t *testing.T, c *cacheEnv) {
		storagetesting.RunWatchListMatchSingle(ctx, t, cacheCreate{c.delegator})
	}},
	// Not a conformance test of k8s.io/apiserver: the consistency checker of the cache, which the gate
	// DetectCacheInconsistency runs in an apiserver.
	{name: "consistency.Checker", run: checkDigests},
}
