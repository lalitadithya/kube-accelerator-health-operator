package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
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
	storagetesting "k8s.io/apiserver/pkg/storage/testing"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// pods is the resource of the example Pods of the tests.
var pods = schema.GroupResource{Resource: "pods"}

// The scheme of the tests: the example types of k8s.io/apiserver.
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

// Describe adds the specs of a driver to the container of the caller.
func Describe(options Options) {
	if options.Cacher {
		describeCacher(options)

		return
	}

	describeConformance(options)
	describeTraps(options)
}

// testEnv is the storage of one test: a Store over a new driver, with the counters and the hook of the tests.
type testEnv struct {
	// store is the store of the test.
	store *mvcc.Store

	// driver is the driver of the store, with its counter and its hook.
	driver *countingDriver

	// codec is the codec of the store, with its counter.
	codec *countingCodec
}

// newEnv returns the env of a test, and closes it at the end of the test.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: testSetup
func newEnv(t T, options Options) *testEnv {
	env := &testEnv{driver: &countingDriver{Driver: options.NewDriver(t)}, codec: &countingCodec{Codec: codec}}

	store, err := mvcc.New(env.driver, mvcc.Config{
		Codec:          env.codec,
		ResourcePrefix: resourcePrefix,
		GroupResource:  pods,
	})
	if err != nil {
		t.Fatalf("failed to create the store: %v", err)
	}

	t.Cleanup(store.Close)
	env.store = store

	return env
}

// listing returns the store of the env for the tests of the pages of a list.
func (env *testEnv) listing() listStore {
	return listStore{Interface: env.store, codec: env.codec}
}

// withTransformer returns the store of the env with the method that changes its transformer.
func (env *testEnv) withTransformer() transformerStore {
	return transformerStore{Interface: env.store, driver: env.driver}
}

// keyValidation returns a KeyValidation: the stored value of a key decodes, with no resourceVersion and no selfLink.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: checkStorageInvariants
func (env *testEnv) keyValidation() storagetesting.KeyValidation {
	return func(ctx context.Context, t *testing.T, key string) {
		entry, _, err := env.driver.Get(ctx, key)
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

// increaseRV returns an IncreaseRVFunc that creates a new key outside the prefix of the Pods.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: increaseRVFunc
func (env *testEnv) increaseRV(name string) storagetesting.IncreaseRVFunc {
	var calls atomic.Int64

	return func(ctx context.Context, t *testing.T) int64 {
		key := fmt.Sprintf("/increaseRV/%s/%d", name, calls.Add(1))

		revision, err := env.driver.Write(ctx, key, []byte("ok"), 0)
		if err != nil {
			t.Fatalf("Could not update increaseRV: %v", err)
		}

		return revision
	}
}

// compaction returns the Compaction of RunTestList: one more revision, and a floor that refuses the older ranges.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: compactStorage
func (env *testEnv) compaction() storagetesting.Compaction {
	increase := env.increaseRV("compact")

	return func(ctx context.Context, t *testing.T, resourceVersion string) {
		revision, err := strconv.ParseInt(resourceVersion, 10, 64)
		if err != nil {
			t.Fatalf("the compaction got the resourceVersion %q: %v", resourceVersion, err)
		}

		increase(ctx, t)
		env.driver.floor.Store(revision)
	}
}

// callsValidation returns a CallsValidation that checks the decodes and the ranges of the lists of listStore.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/storage/etcd3/store_test.go: checkStorageCallsInvariants
func (env *testEnv) callsValidation() storagetesting.CallsValidation {
	return func(t *testing.T, pageSize, estimatedProcessedObjects uint64) {
		if decodes := env.codec.decodes.Swap(0); decodes != estimatedProcessedObjects {
			t.Errorf("unexpected decodes: %d, expected: %d", decodes, estimatedProcessedObjects)
		}

		estimatedGetCalls := uint64(1)

		if pageSize != 0 {
			currLimit := pageSize
			for sum := uint64(1); sum < estimatedProcessedObjects; estimatedGetCalls++ {
				currLimit = min(currLimit*2, sharedtypes.MaxListLimit)
				sum += currLimit
			}
		}

		if reads := env.driver.ranges.Swap(0); reads != estimatedGetCalls {
			t.Fatalf("unexpected reads: %d, want: %d", reads, estimatedGetCalls)
		}
	}
}

// checkSkip fails the spec of a conformance test that skipped, unless the table gives the reason, which it reports.
func checkSkip(name string, skipped bool, reason string) {
	ginkgo.GinkgoHelper()

	switch {
	case skipped && reason == "":
		ginkgo.Fail(fmt.Sprintf("the conformance test %q skipped, and the table gives no reason to skip", name))
	case skipped:
		ginkgo.AddReportEntry("skipped", name+": "+reason)
	}
}

// describeConformance adds a table: each entry runs one conformance test against a new store, as a subtest.
func describeConformance(options Options) {
	var tableEntries []ginkgo.TableEntry

	for _, test := range conformanceTests {
		tableEntries = append(tableEntries, ginkgo.Entry(test.name, test))
	}

	ginkgo.DescribeTable("passes the conformance tests of the storage of k8s.io/apiserver",
		func(test conformanceTest) {
			skipped := false

			subtest := func(t *testing.T) {
				t.Cleanup(func() { skipped = t.Skipped() })
				test.run(t.Context(), t, newEnv(t, options))
			}

			var passed bool

			if options.Name == "" {
				passed = options.Suite().Run(test.name, subtest)
			} else {
				passed = options.Suite().Run(options.Name, func(t *testing.T) { t.Run(test.name, subtest) })
			}

			gomega.Expect(passed).To(
				gomega.BeTrue(),
				"the conformance test %q failed: see the log of the subtest",
				test.name,
			)
			checkSkip(test.name, skipped, "")
		},
		tableEntries,
	)
}
