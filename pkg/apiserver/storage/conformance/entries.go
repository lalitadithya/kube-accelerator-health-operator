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
//   - a list at the revision of an older write, or an inconsistent continue token: RunTestList,
//     RunTestGetListNonRecursive, RunTestListInconsistentContinuation.
//   - a watch with a selector: RunTestWatch, RunTestClusterScopedWatch, RunTestNamespaceScopedWatch.
//   - initial events, or a watch from 0: RunTestWatchFromZero, RunTestKeySchema,
//     RunSendInitialEventsBackwardCompatibility, RunWatchSemantics, RunWatchSemanticInitialEventsExtended,
//     RunWatchListMatchSingle.
//   - bookmarks: RunOptionalTestProgressNotify, RunTestWatchDispatchBookmarkEvents,
//     RunTestOptionalWatchBookmarksWithCorrectResourceVersion.
//   - history: RunTestCompactRevision.
//
// A create-only driver skips the entries that update or delete.
var entries = []entry{
	{name: "RunTestCreate", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestCreate(ctx, t, e.store, e.keyValidation())
	}},
	{name: "RunTestCreateWithKeyExist", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestCreateWithKeyExist(ctx, t, e.store)
	}},
	{name: "RunTestGet", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGet(ctx, t, noTTL{e.store})
	}},
	{name: "RunTestUnconditionalDelete", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestUnconditionalDelete(ctx, t, e.store)
	}},
	{name: "RunTestConditionalDelete", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestConditionalDelete(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestion", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithSuggestion(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestionAndConflict", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithConflict", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteWithConflict(ctx, t, e.store)
	}},
	{name: "RunTestDeleteWithSuggestionOfDeletedObject", updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, e.store)
		}},
	{name: "RunTestValidateDeletionWithSuggestion", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, e.store)
	}},
	{name: "RunTestValidateDeletionWithOnlySuggestionValid", updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, e.store)
		}},
	{name: "RunTestPreconditionalDeleteWithSuggestion", updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, e.store)
		}},
	{name: "RunTestPreconditionalDeleteWithOnlySuggestionPass", updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, e.store)
		}},
	// A suggestion does not stop the read of the object: the store refuses the unsafe delete of a decodable object.
	{name: "RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError",
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestDeleteWithSuggestionAndMissingExpectedTransformOrDecodeError(ctx, t, e.store)
		}},
	// Older reads: it continues a list after a create.
	{name: "RunTestListPaging", olderReads: true, run: func(ctx context.Context, t *testing.T, e *env) {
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
	// Older reads: it lists exactly at earlier revisions, with creates during the pages.
	{name: "RunTestListResourceVersionMatch", olderReads: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestListResourceVersionMatch(ctx, t, e.withTransformer())
	}},
	{name: "RunTestConsistentList", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestConsistentList(ctx, t, e.store, e.increaseRV("increase-rv"), false, true, false)
	}},
	{name: "RunTestGetListRecursivePrefix", run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGetListRecursivePrefix(ctx, t, e.store)
	}},
	{name: "RunTestNamespaceScopedList", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestNamespaceScopedList(ctx, t, e.store)
	}},
	// The update of the case "same data, stale" changes the object. Thus the store writes it, also with no transformer
	// that reports stale data.
	{name: "RunTestGuaranteedUpdate", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGuaranteedUpdate(ctx, t, e.withTransformer(), e.keyValidation())
	}},
	{name: "RunTestGuaranteedUpdateWithConflict", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, e.store)
	}},
	{name: "RunTestGuaranteedUpdateWithSuggestionAndConflict", updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, e.store)
		}},
	// The store keeps the output of the codec, as a transformer with no prefix does. The test does not check the size
	// of the objects: the store makes no estimate of it.
	{name: "RunTestStats", updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestStats(ctx, t, e.store, codec, storagetesting.NewPrefixTransformer(nil, false), false)
	}},
	{name: "RunTestDeleteTriggerWatch", watch: true, updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDeleteTriggerWatch(ctx, t, e.store)
	}},
	{name: "RunTestWatchFromNonZero", watch: true, updates: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchFromNonZero(ctx, t, e.store)
	}},
	{name: "RunTestDelayedWatchDelivery", watch: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestDelayedWatchDelivery(ctx, t, e.store)
	}},
	{name: "RunTestWatchContextCancel", watch: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchContextCancel(ctx, t, e.store)
	}},
	{name: "RunTestWatcherTimeout", watch: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatcherTimeout(ctx, t, e.store)
	}},
	{name: "RunTestWatchDeleteEventObjectHaveLatestRV", watch: true, updates: true,
		run: func(ctx context.Context, t *testing.T, e *env) {
			storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, e.store)
		}},
	{name: "RunTestWatchInitializationSignal", watch: true, run: func(ctx context.Context, t *testing.T, e *env) {
		storagetesting.RunTestWatchInitializationSignal(ctx, t, e.store)
	}},
}
