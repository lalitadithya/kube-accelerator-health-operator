package memory

import (
	"context"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// The scheme of the conformance tests: the example types of k8s.io/apiserver, as the tests of etcd3 have them.
var (
	scheme = runtime.NewScheme()
	codecs = serializer.NewCodecFactory(scheme)
)

// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: init
func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// compactionHistory is the history of the stores of the tests that compact. A short history makes the compaction
// fast.
const compactionHistory = 16

// newStore returns an empty store of the example Pods with the history, as testSetup of etcd3 makes one. The keys of
// the tests start with /pods/.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: testSetup
func newStore(history int) *Store {
	return New(codecs.LegacyCodec(examplev1.SchemeGroupVersion), func() runtime.Object { return &example.Pod{} },
		"/pods/", history)
}

// checkStorageInvariants checks the stored object of key: it decodes, and it has no resourceVersion and no selfLink.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: checkStorageInvariants
func checkStorageInvariants(s *Store) storagetesting.KeyValidation {
	return func(_ context.Context, t *testing.T, key string) {
		s.lock.RLock()
		stored := s.objects[key]
		s.lock.RUnlock()

		if stored == nil {
			t.Fatalf("expecting non empty result on key: %s", key)
		}

		decoded, err := runtime.Decode(codecs.LegacyCodec(examplev1.SchemeGroupVersion), stored.data)
		if err != nil {
			t.Fatalf("expecting successful decode of object from %v\n%v", err, string(stored.data))
		}

		if pod := decoded.(*example.Pod); pod.ResourceVersion != "" || pod.SelfLink != "" {
			t.Errorf("stored object should have empty resource version and selfLink, got %#v", pod.ObjectMeta)
		}
	}
}

// increaseRV returns an IncreaseRVFunc of s: each call is one write, so the revision grows by one. The writes create
// and delete the object name in turn. The tests do not read the namespace of the object.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: increaseRVFunc
func increaseRV(s *Store, name string) storagetesting.IncreaseRVFunc {
	key := "/pods/increase-rv/" + name
	present := false

	return func(ctx context.Context, t *testing.T) int64 {
		var err error
		if present {
			err = s.Delete(ctx, key, &example.Pod{}, nil, storage.ValidateAllObjectFunc, nil, storage.DeleteOptions{})
		} else {
			err = s.Create(ctx, key, &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "increase-rv"}},
				nil, 0)
		}

		if err != nil {
			t.Fatalf("Could not update increaseRV: %v", err)
		}

		present = !present

		revision, err := s.GetCurrentResourceVersion(ctx)
		if err != nil {
			t.Fatal(err)
		}

		return int64(revision)
	}
}

// compact returns the Compaction of s. The store compacts only through its history: the writes of increaseRV push
// the events out of the history until the store has no event up to the resourceVersion.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: compactStorage
func compact(s *Store) storagetesting.Compaction {
	write := increaseRV(s, "compaction")

	return func(ctx context.Context, t *testing.T, resourceVersion string) {
		revision, err := s.Versioner().ParseResourceVersion(resourceVersion)
		if err != nil {
			t.Fatal(err)
		}

		for uint64(s.CompactRevision()) < revision {
			write(ctx, t)
		}
	}
}

// conformance runs a conformance test on a new store with the history, as a subtest of the suite. It fails the spec
// when the subtest fails: the log of the subtest tells why.
func conformance(history int, test func(ctx context.Context, t *testing.T, s *Store)) {
	GinkgoHelper()

	name := CurrentSpecReport().LeafNodeText
	passed := suite.Run(name, func(t *testing.T) {
		test(context.Background(), t, newStore(history))
	})
	Expect(passed).To(BeTrue(), "the conformance test %q failed: see the log of the subtest", name)
}

// The conformance tests of the storage.Interface of k8s.io/apiserver, from store_tests.go and watcher_tests.go, with
// the arguments that the tests of etcd3 give them. The tests that the store does not support are left out:
//
//   - the TTL: RunTestCreateWithTTL and RunTestGuaranteedUpdateWithTTL;
//   - the pages of a list: RunTestList, RunTestListPaging, RunTestListContinuation, and the other tests of pages;
//   - the transformers of etcd, which encrypt the stored data: RunTestGuaranteedUpdate, RunTestWatchError, and the
//     other tests of a failed transform or decode;
//   - the bookmarks that the watch cache sends while a watch has no event: RunOptionalTestProgressNotify and
//     RunTestOptionalWatchBookmarksWithCorrectResourceVersion.
var _ = Describe("The store in memory", func() {
	DescribeTable("passes the conformance tests of the store of k8s.io/apiserver", conformance,
		Entry("RunTestCreate", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestCreate(ctx, t, s, checkStorageInvariants(s))
		}),
		Entry("RunTestCreateWithKeyExist", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestCreateWithKeyExist(ctx, t, s)
		}),
		Entry("RunTestGet", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestGet(ctx, t, s)
		}),
		Entry("RunTestUnconditionalDelete", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestUnconditionalDelete(ctx, t, s)
		}),
		Entry("RunTestConditionalDelete", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestConditionalDelete(ctx, t, s)
		}),
		Entry("RunTestDeleteWithSuggestion", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDeleteWithSuggestion(ctx, t, s)
		}),
		Entry("RunTestDeleteWithSuggestionAndConflict", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, s)
		}),
		Entry("RunTestDeleteWithSuggestionOfDeletedObject", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, s)
		}),
		Entry("RunTestValidateDeletionWithSuggestion", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, s)
		}),
		Entry("RunTestValidateDeletionWithOnlySuggestionValid", History,
			func(ctx context.Context, t *testing.T, s *Store) {
				storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, s)
			}),
		Entry("RunTestDeleteWithConflict", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDeleteWithConflict(ctx, t, s)
		}),
		Entry("RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError", History,
			func(ctx context.Context, t *testing.T, s *Store) {
				storagetesting.RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError(ctx, t, s)
			}),
		Entry("RunTestPreconditionalDeleteWithSuggestion", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, s)
		}),
		Entry("RunTestPreconditionalDeleteWithOnlySuggestionPass", History,
			func(ctx context.Context, t *testing.T, s *Store) {
				storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, s)
			}),
		Entry("RunTestGetListNonRecursive", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, increaseRV(s, "increase-rv"), s)
		}),
		Entry("RunTestGetListRecursivePrefix", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestGetListRecursivePrefix(ctx, t, s)
		}),
		Entry("RunTestKeySchema", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestKeySchema(ctx, t, s)
		}),
		Entry("RunTestGuaranteedUpdateWithConflict", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, s)
		}),
		Entry("RunTestGuaranteedUpdateWithSuggestionAndConflict", History,
			func(ctx context.Context, t *testing.T, s *Store) {
				storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, s)
			}),
		Entry("RunTestStats", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestStats(ctx, t, s, s.codec, storagetesting.NewPrefixTransformer(nil, false), false)
		}),
		Entry("RunTestNamespaceScopedList", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestNamespaceScopedList(ctx, t, s)
		}),
		Entry("RunTestConsistentList", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestConsistentList(ctx, t, s, increaseRV(s, "increase-rv"), false, true, false)
		}),
		Entry("RunTestCompactRevision", compactionHistory, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestCompactRevision(ctx, t, s, increaseRV(s, "increase-rv"), compact(s))
		}),
		Entry("RunTestWatch", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatch(ctx, t, s)
		}),
		Entry("RunTestClusterScopedWatch", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestClusterScopedWatch(ctx, t, s)
		}),
		Entry("RunTestNamespaceScopedWatch", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestNamespaceScopedWatch(ctx, t, s)
		}),
		Entry("RunTestDeleteTriggerWatch", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDeleteTriggerWatch(ctx, t, s)
		}),
		Entry("RunTestWatchFromZero", compactionHistory, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchFromZero(ctx, t, s, compact(s))
		}),
		Entry("RunTestWatchFromNonZero", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchFromNonZero(ctx, t, s)
		}),
		Entry("RunTestDelayedWatchDelivery", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestDelayedWatchDelivery(ctx, t, s)
		}),
		Entry("RunTestWatchContextCancel", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchContextCancel(ctx, t, s)
		}),
		Entry("RunTestWatcherTimeout", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatcherTimeout(ctx, t, s)
		}),
		Entry("RunTestWatchDeleteEventObjectHaveLatestRV", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, s)
		}),
		Entry("RunTestWatchInitializationSignal", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchInitializationSignal(ctx, t, s)
		}),
		Entry("RunTestWatchDispatchBookmarkEvents", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, s, false)
		}),
		Entry("RunSendInitialEventsBackwardCompatibility", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunSendInitialEventsBackwardCompatibility(ctx, t, s)
		}),
		Entry("RunWatchSemantics", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunWatchSemantics(ctx, t, s)
		}),
		Entry("RunWatchSemanticInitialEventsExtended", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunWatchSemanticInitialEventsExtended(ctx, t, s)
		}),
		Entry("RunWatchListMatchSingle", History, func(ctx context.Context, t *testing.T, s *Store) {
			storagetesting.RunWatchListMatchSingle(ctx, t, s)
		}),
	)
})
