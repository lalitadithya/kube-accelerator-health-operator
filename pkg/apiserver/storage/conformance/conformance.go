package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apiserver/pkg/apis/example"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
	"k8s.io/apiserver/pkg/storage"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
	"k8s.io/apiserver/pkg/storage/value"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

const (
	// resourcePrefix is the start of the keys of the example Pods of the tests.
	resourcePrefix = "/pods/"

	// labelTrue is the value of the labels that the tests set.
	labelTrue = "true"

	// maxLimit is the largest page that the store reads when a selector drops objects.
	maxLimit = 10000
)

// pods is the resource of the example Pods of the tests.
var pods = schema.GroupResource{Resource: "pods"}

// The scheme of the tests: the example types of k8s.io/apiserver, as the tests of etcd3 have them.
var (
	// scheme holds the example types.
	scheme = runtime.NewScheme()

	// codecs are the codecs of the scheme.
	codecs = serializer.NewCodecFactory(scheme)

	// codec encodes the example types in the version v1.
	codec = codecs.LegacyCodec(examplev1.SchemeGroupVersion)
)

// init adds the example types to the scheme.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: init
func init() {
	metav1.AddToGroupVersion(scheme, metav1.SchemeGroupVersion)
	utilruntime.Must(example.AddToScheme(scheme))
	utilruntime.Must(examplev1.AddToScheme(scheme))
}

// Options are the options of the specs of a driver.
type Options struct {
	// Suite returns the *testing.T of the suite, which runs the test of each spec as a subtest.
	Suite func() *testing.T

	// Name is the name of the subtests of the driver, such as cacher, in a suite with more than one kind of driver.
	Name string

	// NewDriver returns a new, empty driver for one spec. It closes the driver at the end of the test.
	NewDriver func(t T) mvcc.Driver

	// Cacher runs only the conformance tests through the watch cache, as the tests of the cacher do.
	Cacher bool

	// StoreFeatures adds the feature checker of the apiserver to Cacher, so that the tests of streamed lists run too.
	StoreFeatures bool
}

// Describe adds the specs of a driver to the container of the caller.
func Describe(options Options) {
	if options.Cacher {
		describeCacher(options)

		return
	}

	describeConformance(options)
	describeTraps(options)
}

// T is the part of testing.TB that the specs use. A *testing.T and GinkgoT have it.
type T interface {
	// Helper marks the caller as a helper of the test.
	Helper()

	// Cleanup runs fn at the end of the test.
	Cleanup(fn func())

	// TempDir returns a new temporary folder of the test.
	TempDir() string

	// Fatalf logs the message, and stops the test.
	Fatalf(format string, args ...any)
}

// env is the storage of one test: a Store over a new driver, with the counters and the hook of the tests.
type env struct {
	// store is the store of the test.
	store *mvcc.Store

	// driver is the driver of the store, with its counter and its hook.
	driver *countingDriver

	// codec is the codec of the store, with its counter.
	codec *countingCodec

	// options are the options of the specs of the driver.
	options Options
}

// newEnv returns the env of a test, and closes it at the end of the test.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: testSetup
func newEnv(t T, options Options) *env {
	e := &env{driver: &countingDriver{Driver: options.NewDriver(t)}, codec: &countingCodec{Codec: codec},
		options: options}

	store, err := mvcc.New(e.driver, mvcc.Config{Codec: e.codec,
		NewFunc: func() runtime.Object { return &example.Pod{} }, ResourcePrefix: resourcePrefix,
		GroupResource: pods})
	if err != nil {
		t.Fatalf("failed to create the store: %v", err)
	}

	t.Cleanup(store.Close)
	e.store = store

	return e
}

// rangeHook runs after a range of the driver, with the entries of the range. Its error is the error of the range.
type rangeHook func(ctx context.Context, entries []mvcc.Entry) error

// countingDriver is a driver that counts its ranges, and runs a hook after each range, before the store decodes it.
type countingDriver struct {
	mvcc.Driver

	// ranges counts the ranges of the driver.
	ranges atomic.Uint64

	// floor is the oldest revision that a range can read, after the compaction of RunTestList.
	floor atomic.Int64

	// mu guards hook.
	mu sync.Mutex

	// hook runs after each range, or is nil.
	hook rangeHook
}

// Range implements mvcc.Driver, with the count, the floor and the hook.
func (d *countingDriver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	d.ranges.Add(1)

	if floor := d.floor.Load(); request.Revision > 0 && request.Revision < floor {
		return nil, fmt.Errorf("%w: the test compacted the revisions before %d", mvcc.ErrTooOld, floor)
	}

	response, err := d.Driver.Range(ctx, request)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	hook := d.hook
	d.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, response.Entries); err != nil {
			return nil, err
		}
	}

	return response, nil
}

// setHook sets the hook of the ranges, and returns a function that restores the hook before it.
func (d *countingDriver) setHook(hook rangeHook) func() {
	d.mu.Lock()
	previous := d.hook
	d.hook = hook
	d.mu.Unlock()

	return func() {
		d.mu.Lock()
		d.hook = previous
		d.mu.Unlock()
	}
}

// countingCodec counts the objects that the store decodes while a list of listStore runs.
type countingCodec struct {
	runtime.Codec

	// listing tells that a list of listStore runs.
	listing atomic.Bool

	// decodes counts the decodes of the lists.
	decodes atomic.Uint64
}

// Decode implements runtime.Decoder, and counts the decodes of a list.
func (c *countingCodec) Decode(data []byte, defaults *schema.GroupVersionKind, into runtime.Object) (runtime.Object,
	*schema.GroupVersionKind, error) {
	if c.listing.Load() {
		c.decodes.Add(1)
	}

	return c.Codec.Decode(data, defaults, into)
}

// listStore is the store of an env for the tests of the pages of a list. The codec counts the objects of its lists.
type listStore struct {
	storage.Interface

	// codec counts the decodes of the lists.
	codec *countingCodec
}

// GetList implements storage.Interface.
func (s listStore) GetList(ctx context.Context, key string, opts storage.ListOptions, listObj runtime.Object) error {
	s.codec.listing.Store(true)
	defer s.codec.listing.Store(false)

	return s.Interface.GetList(ctx, key, opts, listObj)
}

// listing returns the store of the env for the tests of the pages of a list.
func (e *env) listing() listStore {
	return listStore{Interface: e.store, codec: e.codec}
}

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
		for i := range entries {
			if _, _, err := transformer.TransformFromStorage(ctx, entries[i].Value,
				value.DefaultContext(entries[i].Key)); err != nil {
				return err
			}
		}

		return nil
	})
}

// withTransformer returns the store of the env with the method that changes its transformer.
func (e *env) withTransformer() transformerStore {
	return transformerStore{Interface: e.store, driver: e.driver}
}

// keyValidation returns a KeyValidation: the stored value of a key decodes, with no resourceVersion and no selfLink.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: checkStorageInvariants
func (e *env) keyValidation() storagetesting.KeyValidation {
	return func(ctx context.Context, t *testing.T, key string) {
		entry, _, err := e.driver.Get(ctx, key)
		if err != nil {
			t.Fatalf("driver.Get failed: %v", err)
		}

		if entry == nil {
			t.Fatalf("expecting non empty result on key: %s", key)
		}

		if _, err := runtime.Decode(codec, entry.Value); err != nil {
			t.Fatalf("expecting successful decode of object from %v\n%v", err, string(entry.Value))
		}

		var stored struct {
			Metadata map[string]any `json:"metadata"`
		}

		if err := json.Unmarshal(entry.Value, &stored); err != nil {
			t.Fatalf("the stored object is not JSON: %v", err)
		}

		if _, ok := stored.Metadata["resourceVersion"]; ok {
			t.Errorf("stored object should have empty resource version, got %v", stored.Metadata)
		}

		if _, ok := stored.Metadata["selfLink"]; ok {
			t.Errorf("stored output should have empty selfLink, got %v", stored.Metadata)
		}
	}
}

// increaseRV returns an IncreaseRVFunc that creates a new key outside the prefix of the Pods, as the tests of etcd3 do.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: increaseRVFunc
func (e *env) increaseRV(name string) storagetesting.IncreaseRVFunc {
	var calls atomic.Int64

	return func(ctx context.Context, t *testing.T) int64 {
		key := fmt.Sprintf("/increaseRV/%s/%d", name, calls.Add(1))

		revision, err := e.driver.Write(ctx, key, []byte("ok"), 0, mvcc.Previous{})
		if err != nil {
			t.Fatalf("Could not update increaseRV: %v", err)
		}

		return revision
	}
}

// compaction returns the Compaction of RunTestList: one more revision, and a floor that refuses the older ranges.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: compactStorage
func (e *env) compaction() storagetesting.Compaction {
	increase := e.increaseRV("compact")

	return func(ctx context.Context, t *testing.T, resourceVersion string) {
		revision, err := strconv.ParseInt(resourceVersion, 10, 64)
		if err != nil {
			t.Fatalf("the compaction got the resourceVersion %q: %v", resourceVersion, err)
		}

		increase(ctx, t)
		e.driver.floor.Store(revision)
	}
}

// callsValidation returns a CallsValidation that checks the decodes and the ranges of the lists of listStore.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: checkStorageCallsInvariants
func (e *env) callsValidation() storagetesting.CallsValidation {
	return func(t *testing.T, pageSize, estimatedProcessedObjects uint64) {
		if decodes := e.codec.decodes.Swap(0); decodes != estimatedProcessedObjects {
			t.Errorf("unexpected decodes: %d, expected: %d", decodes, estimatedProcessedObjects)
		}

		estimatedGetCalls := uint64(1)

		if pageSize != 0 {
			currLimit := pageSize
			for sum := uint64(1); sum < estimatedProcessedObjects; estimatedGetCalls++ {
				currLimit = min(currLimit*2, maxLimit)
				sum += currLimit
			}
		}

		if reads := e.driver.ranges.Swap(0); reads != estimatedGetCalls {
			t.Fatalf("unexpected reads: %d, want: %d", reads, estimatedGetCalls)
		}
	}
}

// entry is a conformance test of k8s.io/apiserver.
type entry struct {
	// name is the name of the function of the test.
	name string

	// run runs the test against the env.
	run func(ctx context.Context, t *testing.T, e *env)
}

// checkSkip fails the spec of a conformance test that skipped, unless its entry gives the reason, which it reports.
func checkSkip(name string, skipped bool, reason string) {
	ginkgo.GinkgoHelper()

	switch {
	case skipped && reason == "":
		ginkgo.Fail(fmt.Sprintf("the conformance test %q skipped, and its entry gives no reason to skip", name))
	case skipped:
		ginkgo.AddReportEntry("skipped", name+": "+reason)
	}
}

// describeConformance adds a table: each entry runs one conformance test against a new store, as a subtest.
func describeConformance(options Options) {
	var tableEntries []ginkgo.TableEntry

	for _, e := range entries {
		tableEntries = append(tableEntries, ginkgo.Entry(e.name, e))
	}

	ginkgo.DescribeTable("passes the conformance tests of the storage of k8s.io/apiserver",
		func(e entry) {
			skipped := false

			test := func(t *testing.T) {
				t.Cleanup(func() { skipped = t.Skipped() })
				e.run(t.Context(), t, newEnv(t, options))
			}

			var passed bool

			if options.Name == "" {
				passed = options.Suite().Run(e.name, test)
			} else {
				passed = options.Suite().Run(options.Name, func(t *testing.T) { t.Run(e.name, test) })
			}

			gomega.Expect(passed).To(gomega.BeTrue(), "the conformance test %q failed: see the log of the subtest",
				e.name)
			checkSkip(e.name, skipped, "")
		},
		tableEntries)
}
