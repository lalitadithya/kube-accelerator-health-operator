package conformance

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// noTTL removes the TTL from the updates of a store. RunTestGet updates an object with a TTL of 1 s that it does not
// check, and the store refuses a TTL.
type noTTL struct {
	storage.Interface
}

// GuaranteedUpdate implements storage.Interface.
func (s noTTL) GuaranteedUpdate(ctx context.Context, key string, destination runtime.Object, ignoreNotFound bool,
	preconditions *storage.Preconditions, tryUpdate storage.UpdateFunc, cachedExistingObject runtime.Object) error {
	return s.Interface.GuaranteedUpdate(ctx, key, destination, ignoreNotFound, preconditions,
		func(input runtime.Object, res storage.ResponseMeta) (runtime.Object, *uint64, error) {
			output, _, err := tryUpdate(input, res)

			return output, nil, err
		}, cachedExistingObject)
}

// entries are the conformance tests of store_tests.go and watcher_tests.go that the narrow contract covers, with the
// arguments of the tests of etcd3. The other tests need:
//
//   - a TTL: RunTestCreateWithTTL, RunTestGuaranteedUpdateWithTTL.
//   - a value transformer: RunTestTransformationFailure, RunTestWatchError, RunWatchErrorIsBlockingFurtherEvents,
//     RunTestGuaranteedUpdateChecksStoredData, RunTestGetListWithErrorAggregation,
//     RunTestGetListWithoutErrorAggregation.
//   - an unsafe delete: RunTestDeleteExpectedTransformOrDecodeError,
//     RunTestDeleteWithConflictAndMissingExpectedTransformOrDecodeError, RunTestWatchWithUnsafeDelete.
//   - an inconsistent continue token: RunTestListInconsistentContinuation.
//   - a watch with a selector: RunTestWatch, RunTestClusterScopedWatch, RunTestNamespaceScopedWatch.
//   - initial events, or a watch from 0: RunTestWatchFromZero, RunTestKeySchema,
//     RunSendInitialEventsBackwardCompatibility, RunWatchSemantics, RunWatchSemanticInitialEventsExtended,
//     RunWatchListMatchSingle.
//   - bookmarks or progress notifications: RunOptionalTestProgressNotify,
//     RunTestOptionalWatchBookmarksWithCorrectResourceVersion.
//   - history: RunTestCompactRevision.
//
// The tests through the watch cache run the tests of the watches with a selector, with initial events and with
// bookmarks.
var entries = []entry{
	{name: "RunTestCreate", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestCreate(ctx, t, e.store, e.keyValidation())
	}},
	{name: "RunTestCreateWithKeyExist", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestCreateWithKeyExist(ctx, t, e.store)
	}},
	{name: "RunTestGet", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGet(ctx, t, noTTL{e.store})
	}},
	{name: "RunTestUnconditionalDelete", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestUnconditionalDelete(ctx, t, e.store)
	}},
	{name: "RunTestConditionalDelete", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestConditionalDelete(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestion", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithSuggestion(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestionAndConflict", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithConflict", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithConflict(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestionOfDeletedObject", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, e.store)
	}},
	{name: "RunTestValidateDeletionWithSuggestion", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, e.store)
	}},
	{name: "RunTestValidateDeletionWithOnlySuggestionValid", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, e.store)
	}},
	{name: "RunTestPreconditionalDeleteWithSuggestion", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, e.store)
	}},
	{name: "RunTestPreconditionalDeleteWithOnlySuggestionPass", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, e.store)
	}},
	// A suggestion does not stop the read of the object: the store refuses the unsafe delete of a decodable object.
	{name: "RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError",
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError(ctx, t, e.store)
		}},
	// The compaction adds a revision and sets a floor in the driver: see env.compaction.
	{name: "RunTestList", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestList(ctx, t, e.store, e.compaction(), false, nil)
	}},
	// It lists one key at the revisions of the last writes: the slots of the counter serve them.
	{name: "RunTestGetListNonRecursive", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGetListNonRecursive(ctx, t, e.increaseRV("increase-rv"), e.store)
	}},
	// It continues a list after a create: the store reads the older revision of the list.
	{name: "RunTestListPaging", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListPaging(ctx, t, e.store)
	}},
	{name: "RunTestListContinuation", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListContinuation(ctx, t, e.listing(), e.callsValidation())
	}},
	{name: "RunTestListPaginationRareObject", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListPaginationRareObject(ctx, t, e.listing(), e.callsValidation())
	}},
	{name: "RunTestListContinuationWithFilter", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListContinuationWithFilter(ctx, t, e.listing(), e.callsValidation())
	}},
	// It lists exactly at earlier revisions, with creates during the pages.
	{name: "RunTestListResourceVersionMatch", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListResourceVersionMatch(ctx, t, e.withTransformer())
	}},
	{name: "RunTestConsistentList", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestConsistentList(ctx, t, e.store, e.increaseRV("increase-rv"), false, true, false)
	}},
	{name: "RunTestGetListRecursivePrefix", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGetListRecursivePrefix(ctx, t, e.store)
	}},
	{name: "RunTestNamespaceScopedList", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestNamespaceScopedList(ctx, t, e.store)
	}},
	// The update of the case "same data, stale" changes the object. Thus the store writes it, also with no transformer
	// that reports stale data.
	{name: "RunTestGuaranteedUpdate", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGuaranteedUpdate(ctx, t, e.withTransformer(), e.keyValidation())
	}},
	{name: "RunTestGuaranteedUpdateWithConflict", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, e.store)
	}},
	{name: "RunTestGuaranteedUpdateWithSuggestionAndConflict", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, e.store)
	}},
	// The store keeps the output of the codec, as a transformer with no prefix does. The test does not check the size
	// of the objects: the store makes no estimate of it.
	{name: "RunTestStats", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestStats(ctx, t, e.store, codec, storagetesting.NewPrefixTransformer(nil, false), false)
	}},
	{name: "RunTestDeleteTriggerWatch", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteTriggerWatch(ctx, t, e.store)
	}},
	{name: "RunTestWatchFromNonZero", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchFromNonZero(ctx, t, e.store)
	}},
	{name: "RunTestDelayedWatchDelivery", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDelayedWatchDelivery(ctx, t, e.store)
	}},
	{name: "RunTestWatchContextCancel", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchContextCancel(ctx, t, e.store)
	}},
	{name: "RunTestWatcherTimeout", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatcherTimeout(ctx, t, e.store)
	}},
	{name: "RunTestWatchDeleteEventObjectHaveLatestRV", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, e.store)
	}},
	{name: "RunTestWatchInitializationSignal", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchInitializationSignal(ctx, t, e.store)
	}},
	// The store sends no bookmark, as etcd3 with no progress notification.
	{name: "RunTestWatchDispatchBookmarkEvents", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, e.store, false)
	}},
}
