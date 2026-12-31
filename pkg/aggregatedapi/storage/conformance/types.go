package conformance

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/storage"
	cacherstorage "k8s.io/apiserver/pkg/storage/cacher"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/component-base/featuregate"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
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

// keyOfOtherName is the reason why RunTestKeySchema and RunTestGuaranteedUpdate get no periodic consistency check.
const keyOfOtherName = "the test writes an object at a key that is not the key of its name"

// skipWatchFromZero is the reason why RunTestWatchFromZero skips its second half, which checks only the watch cache.
const skipWatchFromZero = "no compaction of the history of the watch cache: it needs the unexported state of the cacher"

const (
	// resourcePrefix is the start of the keys of the example Pods of the tests.
	resourcePrefix = "/pods/"

	// labelTrue is the value of the labels that the tests set.
	labelTrue = "true"
)

// Options are the options of the specs of a driver.
type Options struct {
	// Suite returns the *testing.T of the suite, which runs the test of each spec as a subtest.
	Suite func() *testing.T

	// Name is the name of the subtests, such as cacher-apiserver.
	Name string

	// NewDriver returns a new, empty driver for one spec. It closes the driver at the end of the test.
	NewDriver func(t T) mvcc.Driver

	// Cacher runs only the conformance tests through the watch cache, with the feature checker of the apiserver.
	Cacher bool
}

// T is the part of testing.TB that the specs use. A *testing.T and GinkgoT have it.
type T interface {
	// Helper marks the caller as a helper of the test.
	Helper()

	// Cleanup runs fn at the end of the test.
	Cleanup(fn func())

	// Fatalf logs the message, and stops the test.
	Fatalf(format string, args ...any)
}

// rangeHook runs after a range of the driver, with the entries of the range. Its error is the error of the range.
type rangeHook func(ctx context.Context, entries []mvcc.Entry) error

// conformanceTest is a conformance test of k8s.io/apiserver.
type conformanceTest struct {
	// name is the name of the function of the test.
	name string

	// run runs the test against the env.
	run func(ctx context.Context, t *testing.T, env *testEnv)
}

// watchTimeout is the longest wait for the end of a watch of a trap.
const watchTimeout = 10 * time.Second
