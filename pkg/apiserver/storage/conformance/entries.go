package conformance

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// noTTL is a store that removes the TTL of its updates: RunTestGet sets a TTL that it does not check.
type noTTL struct {
	storage.Interface
}

// GuaranteedUpdate implements storage.Interface.
func (s noTTL) GuaranteedUpdate(
	ctx context.Context,
	key string,
	destination runtime.Object,
	ignoreNotFound bool,
	preconditions *storage.Preconditions,
	tryUpdate storage.UpdateFunc,
	cachedExistingObject runtime.Object,
) error {
	updateWithoutTTL := func(input runtime.Object, responseMeta storage.ResponseMeta) (runtime.Object, *uint64, error) {
		output, _, err := tryUpdate(input, responseMeta)

		return output, nil, err
	}

	return s.Interface.GuaranteedUpdate(
		ctx,
		key,
		destination,
		ignoreNotFound,
		preconditions,
		updateWithoutTTL,
		cachedExistingObject,
	)
}

// conformanceTests are the conformance tests of store_tests.go and watcher_tests.go that the narrow contract covers.
var conformanceTests = []conformanceTest{
	{
		name: "RunTestCreate",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestCreate(ctx, t, env.store, env.keyValidation())
		},
	},
	{
		name: "RunTestCreateWithKeyExist",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestCreateWithKeyExist(ctx, t, env.store)
		},
	},
	{
		name: "RunTestGet",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGet(ctx, t, noTTL{env.store})
		},
	},
	{
		name: "RunTestUnconditionalDelete",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestUnconditionalDelete(ctx, t, env.store)
		},
	},
	{
		name: "RunTestConditionalDelete",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestConditionalDelete(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDeleteWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDeleteWithSuggestion(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDeleteWithSuggestionAndConflict",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDeleteWithSuggestionAndConflict(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDeleteWithConflict",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDeleteWithConflict(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDeleteWithSuggestionOfDeletedObject",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDeleteWithSuggestionOfDeletedObject(ctx, t, env.store)
		},
	},
	{
		name: "RunTestValidateDeletionWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestValidateDeletionWithSuggestion(ctx, t, env.store)
		},
	},
	{
		name: "RunTestValidateDeletionWithOnlySuggestionValid",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestValidateDeletionWithOnlySuggestionValid(ctx, t, env.store)
		},
	},
	{
		name: "RunTestPreconditionalDeleteWithSuggestion",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestPreconditionalDeleteWithSuggestion(ctx, t, env.store)
		},
	},
	{
		name: "RunTestPreconditionalDeleteWithOnlySuggestionPass",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestPreconditionalDeleteWithOnlySuggestionPass(ctx, t, env.store)
		},
	},
	{
		name: "RunTestList",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestList(ctx, t, env.store, env.compaction(), false, nil)
		},
	},
	{
		name: "RunTestGetListNonRecursive",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGetListNonRecursive(ctx, t, env.increaseRV("increase-rv"), env.store)
		},
	},
	{
		name: "RunTestListPaging",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestListPaging(ctx, t, env.store)
		},
	},
	{
		name: "RunTestListContinuation",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestListContinuation(ctx, t, env.listing(), env.callsValidation())
		},
	},
	{
		name: "RunTestListPaginationRareObject",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestListPaginationRareObject(ctx, t, env.listing(), env.callsValidation())
		},
	},
	{
		name: "RunTestListContinuationWithFilter",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestListContinuationWithFilter(ctx, t, env.listing(), env.callsValidation())
		},
	},
	{
		name: "RunTestListResourceVersionMatch",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestListResourceVersionMatch(ctx, t, env.withTransformer())
		},
	},
	{
		name: "RunTestConsistentList",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestConsistentList(ctx, t, env.store, env.increaseRV("increase-rv"), false, true, false)
		},
	},
	{
		name: "RunTestGetListRecursivePrefix",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGetListRecursivePrefix(ctx, t, env.store)
		},
	},
	{
		name: "RunTestNamespaceScopedList",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestNamespaceScopedList(ctx, t, env.store)
		},
	},
	{
		name: "RunTestGuaranteedUpdate",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGuaranteedUpdate(ctx, t, env.withTransformer(), env.keyValidation())
		},
	},
	{
		name: "RunTestGuaranteedUpdateWithConflict",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGuaranteedUpdateWithConflict(ctx, t, env.store)
		},
	},
	{
		name: "RunTestGuaranteedUpdateWithSuggestionAndConflict",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestGuaranteedUpdateWithSuggestionAndConflict(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDeleteTriggerWatch",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDeleteTriggerWatch(ctx, t, env.store)
		},
	},
	{
		name: "RunTestWatchFromNonZero",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestWatchFromNonZero(ctx, t, env.store)
		},
	},
	{
		name: "RunTestDelayedWatchDelivery",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestDelayedWatchDelivery(ctx, t, env.store)
		},
	},
	{
		name: "RunTestWatchContextCancel",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestWatchContextCancel(ctx, t, env.store)
		},
	},
	{
		name: "RunTestWatcherTimeout",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestWatcherTimeout(ctx, t, env.store)
		},
	},
	{
		name: "RunTestWatchDeleteEventObjectHaveLatestRV",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestWatchDeleteEventObjectHaveLatestRV(ctx, t, env.store)
		},
	},
	{
		name: "RunTestWatchDispatchBookmarkEvents",
		run: func(ctx context.Context, t *testing.T, env *testEnv) {
			storagetesting.RunTestWatchDispatchBookmarkEvents(ctx, t, env.store, false)
		},
	},
}
