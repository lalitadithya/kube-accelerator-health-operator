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
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/component-base/featuregate"
	featuregatetesting "k8s.io/component-base/featuregate/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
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

// cacheEnv is the storage of one test through the watch cache: a cacher and its delegator over the store of a testEnv.
type cacheEnv struct {
	*testEnv

	// cacher is the watch cache of the test.
	cacher *cacherstorage.Cacher

	// delegator is the storage of the test: the cacher in front of the store.
	delegator *cacherstorage.CacheDelegator
}

// cacheSetup holds the options of the cacher of a test.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: setupOptions
type cacheSetup struct {
	// keyFunc returns the key of an object.
	keyFunc func(runtime.Object) (string, error)

	// indexerFuncs are the trigger functions of the cacher.
	indexerFuncs storage.IndexerFuncs

	// indexers are the indexes of the cacher.
	indexers toolscache.Indexers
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
	setup.indexers = toolscache.Indexers{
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

	setup := &cacheSetup{
		keyFunc: func(obj runtime.Object) (string, error) {
			return storage.NamespaceKeyFunc(resourcePrefix, obj)
		},
	}
	for _, option := range cacheOptions {
		option(setup)
	}

	env := &cacheEnv{testEnv: newEnv(t, options)}

	cacher, err := cacherstorage.NewCacherFromConfig(cacherstorage.Config{
		Storage:             env.store,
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

	env.cacher = cacher
	env.delegator = cacherstorage.NewCacheDelegator(cacher, env.store)

	t.Cleanup(func() {
		env.delegator.Stop()
		env.cacher.Stop()
	})

	ctx, cancel := context.WithTimeout(t.Context(), readyTimeout)
	defer cancel()

	if err := cacher.Wait(ctx); err != nil {
		t.Fatalf("the cache did not get ready: %v", err)
	}

	time.Sleep(dispatcherStart)

	return env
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

// cacheTest is a conformance test of k8s.io/apiserver through the watch cache.
type cacheTest struct {
	// name is the name of the function of the test, and of its variant.
	name string

	// gates are the feature gates of the test.
	gates map[featuregate.Feature]bool

	// options are the options of the cacher of the test.
	options []cacheOption

	// skip is the reason why the test skips a part, or empty for a test that must not skip.
	skip string

	// noCheck is the reason why the consistency checker of the cache does not check each checkPeriod, or empty.
	noCheck string

	// run runs the test against the cache env.
	run func(ctx context.Context, t *testing.T, env *cacheEnv)
}

// describeCacher adds a table: each entry runs one conformance test through the watch cache, as a subtest.
func describeCacher(options Options) {
	tableEntries := make([]ginkgo.TableEntry, 0, len(cacheTests))

	for _, test := range cacheTests {
		tableEntries = append(tableEntries, ginkgo.Entry(test.name, test))
	}

	ginkgo.Describe("with the feature checker of the apiserver", ginkgo.Ordered, ginkgo.ContinueOnFailure, func() {
		ginkgo.BeforeAll(func() {
			ginkgo.DeferCleanup(mvcc.UseStoreFeatures())
		})

		ginkgo.DescribeTable("passes the conformance tests of the storage of k8s.io/apiserver through the watch cache",
			func(test cacheTest) {
				skipped := false

				subtest := func(t *testing.T) {
					t.Cleanup(func() { skipped = t.Skipped() })

					featuregatetesting.SetFeatureGateDuringTest(
						t,
						utilfeature.DefaultFeatureGate,
						features.DetectCacheInconsistency,
						true,
					)

					if test.noCheck == "" {
						t.Cleanup(CheckCaches(checkPeriod))
					}

					for gate, enabled := range test.gates {
						featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, gate, enabled)
					}

					test.run(t.Context(), t, newCacheEnv(t, options, test.options...))
				}

				passed := options.Suite().Run(options.Name, func(t *testing.T) { t.Run(test.name, subtest) })

				gomega.Expect(passed).To(
					gomega.BeTrue(),
					"the conformance test %q failed: see the log of the subtest",
					test.name,
				)
				checkSkip(test.name, skipped, test.skip)
			},
			tableEntries,
		)
	})
}

// cacheCreate waits after each create until the watch cache has the object, for the tests of the streamed lists.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go: createWrapper
type cacheCreate struct {
	*cacherstorage.CacheDelegator
}

// Create implements storage.Interface.
func (c cacheCreate) Create(ctx context.Context, key string, obj, out runtime.Object, ttl uint64) error {
	if err := c.CacheDelegator.Create(ctx, key, obj, out, ttl); err != nil {
		return err
	}

	err := wait.PollUntilContextTimeout(
		ctx,
		100*time.Millisecond,
		wait.ForeverTestTimeout,
		true,
		func(ctx context.Context) (bool, error) {
			current := &example.Pod{}

			err := c.Get(ctx, key, storage.GetOptions{ResourceVersion: "0"}, current)

			switch {
			case storage.IsNotFound(err):
				return false, nil
			case err != nil:
				return false, fmt.Errorf("failed to get the object from the watch cache: %w", err)
			default:
				return apiequality.Semantic.DeepEqual(current, out), nil
			}
		},
	)
	if err != nil {
		return fmt.Errorf("failed to wait for the object %s in the watch cache: %w", key, err)
	}

	return nil
}

// checkDigests compares the cache with the store after writes.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/consistency/checker.go: Checker.check
func checkDigests(ctx context.Context, t *testing.T, env *cacheEnv) {
	t.Helper()

	last := writePods(ctx, t, env)

	options := storage.ListOptions{
		ResourceVersion: "0",
		Recursive:       true,
		Predicate:       storage.Everything,
	}

	err := wait.PollUntilContextTimeout(
		ctx,
		100*time.Millisecond,
		wait.ForeverTestTimeout,
		true,
		func(ctx context.Context) (bool, error) {
			list := &example.PodList{}
			if err := env.cacher.GetList(ctx, resourcePrefix, options, list); err != nil {
				return false, fmt.Errorf("failed to list the watch cache: %w", err)
			}

			return list.ResourceVersion == last, nil
		},
	)
	if err != nil {
		t.Fatalf("the cache did not get the revision %s: %v", last, err)
	}

	checker := consistency.NewChecker(
		resourcePrefix,
		pods,
		func() runtime.Object { return &example.PodList{} },
		env.cacher,
		env.store,
	)

	digests, err := checker.CalculateDigests(ctx)
	if err != nil {
		t.Fatalf("CalculateDigests failed: %v", err)
	}

	if digests.CacheDigest != digests.EtcdDigest || digests.DiffDetail != nil {
		t.Fatalf("the cache differs from the store at the revision %s: %+v", digests.ResourceVersion, digests)
	}
}

// writePods creates five Pods through the watch cache, updates one, deletes one, and returns the last resourceVersion.
func writePods(ctx context.Context, t *testing.T, env *cacheEnv) string {
	t.Helper()

	for i := range 5 {
		pod := &example.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: fmt.Sprintf("pod-%d", i)}}
		if err := env.delegator.Create(ctx, "/pods/ns/"+pod.Name, pod, &example.Pod{}, 0); err != nil {
			t.Fatalf("Create failed: %v", err)
		}
	}

	addLabel := storage.SimpleUpdate(func(obj runtime.Object) (runtime.Object, error) {
		pod, ok := obj.(*example.Pod)
		if !ok {
			return nil, fmt.Errorf("not a Pod: %T", obj)
		}

		pod.Labels = map[string]string{"updated": labelTrue}

		return pod, nil
	})

	err := env.delegator.GuaranteedUpdate(ctx, "/pods/ns/pod-0", &example.Pod{}, false, nil, addLabel, nil)
	if err != nil {
		t.Fatalf("GuaranteedUpdate failed: %v", err)
	}

	deleted := &example.Pod{}

	err = env.delegator.Delete(
		ctx,
		"/pods/ns/pod-1",
		deleted,
		nil,
		storage.ValidateAllObjectFunc,
		nil,
		storage.DeleteOptions{},
	)
	if err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	return deleted.ResourceVersion
}

// snapshots sets the gate ListFromCacheSnapshot, which lets the cache serve the lists at an earlier revision.
func snapshots(enabled bool) map[featuregate.Feature]bool {
	return map[featuregate.Feature]bool{features.ListFromCacheSnapshot: enabled}
}

// keyOfOtherName is the reason why RunTestKeySchema and RunTestGuaranteedUpdate get no periodic consistency check.
const keyOfOtherName = "the test writes an object at a key that is not the key of its name"

// skipWatchFromZero is the reason why RunTestWatchFromZero skips its second half, which checks only the watch cache.
const skipWatchFromZero = "no compaction of the history of the watch cache: it needs the unexported state of the cacher"

// cacheTests are the conformance tests that the tests of the cacher run, with their arguments.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/cacher/cacher_test.go
var cacheTests = []cacheTest{
	{
		name: "RunTestGet",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGet(ctx, t, noTTL{Interface: env.delegator})
		},
	},
	{
		name: "RunTestUnconditionalDelete",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestUnconditionalDelete(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestConditionalDelete",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestConditionalDelete(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestDeleteWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDeleteWithSuggestion(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestDeleteWithSuggestionAndConflict",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestDeleteWithSuggestionOfDeletedObject",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestValidateDeletionWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestValidateDeletionWithOnlySuggestionValid",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestDeleteWithConflict",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDeleteWithConflict(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestPreconditionalDeleteWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestPreconditionalDeleteWithOnlySuggestionPass",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, env.delegator)
		},
	},
	{
		name:  "RunTestConsistentList with ListFromCacheSnapshot",
		gates: snapshots(true),
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestConsistentList(ctx, t, env.delegator, env.increaseRV("increase-rv"), true, false, true)
		},
	},
	{
		name:  "RunTestConsistentList without ListFromCacheSnapshot",
		gates: snapshots(false),
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestConsistentList(ctx, t, env.delegator, env.increaseRV("increase-rv"), true, false, false)
		},
	},
	{
		name:  "RunTestGetListNonRecursive with ListFromCacheSnapshot",
		gates: snapshots(true),
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, env.increaseRV("increase-rv"), env.delegator)
		},
	},
	{
		name:  "RunTestGetListNonRecursive without ListFromCacheSnapshot",
		gates: snapshots(false),
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, env.increaseRV("increase-rv"), env.delegator)
		},
	},
	{
		name: "RunTestGetListRecursivePrefix",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGetListRecursivePrefix(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestListPaging",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestListPaging(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestListContinuation",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestListContinuation(ctx, t, env.delegator, noCalls)
		},
	},
	{
		name: "RunTestListPaginationRareObject",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestListPaginationRareObject(ctx, t, env.delegator, noCalls)
		},
	},
	{
		name: "RunTestListContinuationWithFilter",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestListContinuationWithFilter(ctx, t, env.delegator, noCalls)
		},
	},
	{
		name:    "RunTestNamespaceScopedList",
		options: []cacheOption{nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestNamespaceScopedList(ctx, t, env.delegator)
		},
	},
	{
		name:    "RunTestGuaranteedUpdate",
		noCheck: keyOfOtherName,
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			store := transformerStore{Interface: env.delegator, driver: env.driver}
			storagetesting.RunTestGuaranteedUpdate(ctx, t, store, env.keyValidation())
		},
	},
	{
		name: "RunTestGuaranteedUpdateWithConflict",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestGuaranteedUpdateWithSuggestionAndConflict",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, env.delegator)
		},
	},
	{
		name:    "RunTestKeySchema",
		noCheck: keyOfOtherName,
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestKeySchema(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatch",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatch(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatchFromZero",
		skip: skipWatchFromZero,
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatchFromZero(ctx, t, env.delegator, nil)
		},
	},
	{
		name: "RunTestDeleteTriggerWatch",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDeleteTriggerWatch(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatchFromNonZero",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatchFromNonZero(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestDelayedWatchDelivery",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestDelayedWatchDelivery(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatcherTimeout",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatcherTimeout(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatchDeleteEventObjectHaveLatestRV",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, env.delegator)
		},
	},
	{
		name:    "RunTestClusterScopedWatch",
		options: []cacheOption{clusterScoped, nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestClusterScopedWatch(ctx, t, env.delegator)
		},
	},
	{
		name:    "RunTestNamespaceScopedWatch",
		options: []cacheOption{nodeNameAndNamespaceIndex},
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestNamespaceScopedWatch(ctx, t, env.delegator)
		},
	},
	{
		name: "RunTestWatchDispatchBookmarkEvents",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, env.delegator, true)
		},
	},
	{
		name: "RunTestOptionalWatchBookmarksWithCorrectResourceVersion",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunTestOptionalWatchBookmarksWithCorrectResourceVersion(ctx, t, env.delegator)
		},
	},
	{
		name: "RunSendInitialEventsBackwardCompatibility",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunSendInitialEventsBackwardCompatibility(ctx, t, env.delegator)
		},
	},
	{
		name: "RunWatchSemantics",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunWatchSemantics(ctx, t, cacheCreate{env.delegator})
		},
	},
	{
		name: "RunWatchSemanticInitialEventsExtended",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunWatchSemanticInitialEventsExtended(ctx, t, cacheCreate{env.delegator})
		},
	},
	{
		name: "RunWatchListMatchSingle",
		run: func(ctx context.Context, t *testing.T, env *cacheEnv) {
			storagetesting.RunWatchListMatchSingle(ctx, t, cacheCreate{env.delegator})
		},
	},
	{
		name: "consistency.Checker",
		run:  checkDigests,
	},
}
