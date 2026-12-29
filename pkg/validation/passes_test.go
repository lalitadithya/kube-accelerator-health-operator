package validation

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// requestCounts is the transport of a client of the passes, which counts its calls on the ValidationRequests.
type requestCounts struct {
	http.RoundTripper

	// calls counts the calls on the ValidationRequests.
	calls atomic.Int32
	// statusWrites counts the writes of the status of a ValidationRequest.
	statusWrites atomic.Int32
	// conflicts counts the calls on the ValidationRequests that got the code 409.
	conflicts atomic.Int32
}

// RoundTrip sends request, and counts a call on the ValidationRequests, its status writes and its conflicts.
func (c *requestCounts) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := c.RoundTripper.RoundTrip(request)

	onRequests := strings.Contains(request.URL.Path, "/validationrequests")
	if !onRequests {
		return response, err
	}

	c.calls.Add(1)

	statusWrite := request.Method == http.MethodPatch && strings.HasSuffix(request.URL.Path, "/status")
	if statusWrite {
		c.statusWrites.Add(1)
	}

	conflict := err == nil && response.StatusCode == http.StatusConflict
	if conflict {
		c.conflicts.Add(1)
	}

	return response, err
}

// countedClient returns a client of the passes that reads the cache, and counts its calls on the ValidationRequests.
func countedClient() (client.Client, *requestCounts) {
	GinkgoHelper()

	counts := &requestCounts{}

	config := rest.CopyConfig(env.Config)
	config.Wrap(func(transport http.RoundTripper) http.RoundTripper {
		counts.RoundTripper = transport

		return counts
	})

	counted, err := client.New(config, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: informers},
	})
	Expect(err).NotTo(HaveOccurred())

	return counted, counts
}

// laggingRequest is the client of a pass that reads an older copy of one ValidationRequest, as a cache that lags.
type laggingRequest struct {
	client.Client

	// older is the copy of the request that the pass reads.
	older *incidentv1alpha1.ValidationRequest
}

// Get reads the older copy of its request, and reads each other object with the client.
func (l laggingRequest) Get(
	ctx context.Context,
	key client.ObjectKey,
	obj client.Object,
	opts ...client.GetOption,
) error {
	validationRequest, isRequest := obj.(*incidentv1alpha1.ValidationRequest)

	ofOlderCopy := isRequest && key.Name == l.older.Name
	if ofOlderCopy {
		l.older.DeepCopyInto(validationRequest)

		return nil
	}

	return l.Client.Get(ctx, key, obj, opts...)
}

// reportProgress writes a field of the status of a test runner object, with no condition, as a runner that measures.
func reportProgress(ctx context.Context, namespace, objectName string) {
	GinkgoHelper()

	testRun := &unstructured.Unstructured{}
	testRun.SetGroupVersionKind(testRunGVK)

	Expect(env.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: objectName}, testRun)).To(Succeed())
	Expect(unstructured.SetNestedField(testRun.Object, int64(50), "status", "progressPercent")).To(Succeed())
	Expect(env.Client.Status().Update(ctx, testRun)).To(Succeed())
}

// readerCounts is the reader of the live API of the passes, which counts its reads of each kind.
type readerCounts struct {
	client.Reader

	// mu guards gets.
	mu sync.Mutex
	// gets counts the reads of each kind.
	gets map[string]int
}

// Get counts the read of the kind of obj, and reads it from the API server.
func (c *readerCounts) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	gvk, err := apiutil.GVKForObject(obj, env.Scheme)
	if err == nil {
		c.mu.Lock()
		c.gets[gvk.Kind]++
		c.mu.Unlock()
	}

	return c.Reader.Get(ctx, key, obj, opts...)
}

// count returns the reads of the kind, and starts the count of the kind again.
func (c *readerCounts) count(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	reads := c.gets[kind]
	delete(c.gets, kind)

	return reads
}

// countReads makes the passes of the harness count their live reads.
func (h *harness) countReads() *readerCounts {
	counts := &readerCounts{Reader: h.reconciler.APIReader, gets: map[string]int{}}
	h.reconciler.APIReader = counts

	return counts
}

// countTestObjectReads makes the passes of the harness count their reads of the test objects in the cache.
func (h *harness) countTestObjectReads() *readerCounts {
	counts := &readerCounts{Reader: h.reconciler.Cache, gets: map[string]int{}}
	h.reconciler.Cache = counts

	return counts
}

// countControllerReads makes the controller of startController count its live reads.
func (h *harness) countControllerReads() *readerCounts {
	counts := &readerCounts{gets: map[string]int{}}
	h.liveReader = func(reader client.Reader) client.Reader {
		counts.Reader = reader

		return counts
	}

	return counts
}

// The cost of the passes: the reads that a pass makes, and the events that queue a pass.
var _ = Describe("The passes of the ValidationRequests", func() {
	It("reads no request from the API server in a pass where the test objects of two groups fail",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, first, second := harness.name("vr"), harness.name("node-a"), harness.name("node-b")
			harness.createNodes(ctx, first, second)
			harness.createRequest(ctx, name, []string{first, second}, "basic")

			running := harness.passUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
			Expect(countPhases(running)).To(HaveKeyWithValue(incidentv1alpha1.ValidationPhaseRunning, 2))

			harness.finishRunning(ctx, running, failed)
			counts := harness.countReads()

			Expect(harness.pass(ctx, name)).To(Succeed())
			Expect(countPhases(get(ctx, name))).To(HaveKeyWithValue(incidentv1alpha1.ValidationPhaseFailed, 2))
			Expect(counts.count("ValidationRequest")).To(BeZero(), "the version check of the pass is in memory")
		},
	)

	It("reads no test object of an ended request again, after a pass finds none", func(ctx SpecContext) {
		harness := newHarness(ctx, runnerTest("basic"))
		name, nodeName := harness.name("vr"), harness.name("node")
		harness.createNodes(ctx, nodeName)
		harness.createRequest(ctx, name, []string{nodeName}, "basic")

		Expect(harness.run(ctx, name, harness.finishing(passed)).Status.Phase).
			To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

		counts := harness.countTestObjectReads()
		harness.passes(ctx, name, 3)
		counts.count(testRunGVK.Kind)

		harness.passes(ctx, name, 2)
		Expect(counts.count(testRunGVK.Kind)).To(BeZero())
	})

	It("stops the starts of a pass after the API server refuses a field of a test object", func(ctx SpecContext) {
		validationTest := runnerTest("basic")
		validationTest.Spec.Template.Raw = []byte(`{"apiVersion":"tests.example.com/v1alpha1","kind":"TestRun",` +
			`"spec":{"image":"test-image:latest","imagee":"test-image:latest"}}`)
		harness := newHarness(ctx, validationTest)
		name, first, second := harness.name("vr"), harness.name("node-a"), harness.name("node-b")
		harness.createNodes(ctx, first, second)
		harness.createRequest(ctx, name, []string{first, second}, "basic")

		ended := harness.run(ctx, name)

		Expect(ended.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
		Expect(ended.Status.TestGroups).To(ConsistOf(
			And(HaveField("Phase", incidentv1alpha1.ValidationPhaseFailed), HaveField("Attempts", HaveLen(1))),
			And(HaveField("Phase", incidentv1alpha1.ValidationPhasePending), HaveField("Attempts", BeEmpty())),
		))
	})

	It("ends a pass whose cached request is older than its last status write, with no call and no conflict",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, name, []string{nodeName}, "basic")

			running := harness.passUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
			harness.finishRunning(ctx, running, passed)
			Expect(harness.pass(ctx, name)).To(Succeed())
			Expect(get(ctx, name).Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

			counted, counts := countedClient()
			harness.reconciler.Client = laggingRequest{Client: counted, older: running}

			_, err := harness.reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
			Expect(err).NotTo(HaveOccurred())

			Expect(counts.conflicts.Load()).To(BeZero(), "the conflicts of the pass")
			Expect(counts.calls.Load()).To(BeZero(), "the calls of the pass on the ValidationRequests")
			Expect(get(ctx, name).Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
		},
	)

	It("records the start of the tests in the one status write of a pass: the phase Running and the running attempts",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, first, second := harness.name("vr"), harness.name("node-a"), harness.name("node-b")
			harness.createNodes(ctx, first, second)
			harness.createRequest(ctx, name, []string{first, second}, "basic")

			Expect(harness.pass(ctx, name)).To(Succeed())
			Expect(get(ctx, name).Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))

			counted, counts := countedClient()
			harness.reconciler.Client = counted

			Expect(harness.pass(ctx, name)).To(Succeed())

			started := get(ctx, name)
			Expect(started.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
			Expect(started.Status.TestGroups).To(HaveLen(2))
			Expect(started.Status.TestGroups).To(HaveEach(HaveField(
				"Attempts",
				ConsistOf(HaveField("Phase", incidentv1alpha1.ValidationPhaseRunning)),
			)))
			Expect(counts.statusWrites.Load()).To(BeEquivalentTo(1), "the status writes of the pass")
		},
	)

	It("starts an attempt at the creation of its test object, also of an object that an earlier pass created",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, name, []string{nodeName}, "basic")

			running := harness.passUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
			objectName := running.Status.TestGroups[0].Attempts[0].ObjectName
			testObject, exists := harness.object(ctx, "basic", objectName)
			Expect(exists).To(BeTrue())

			time.Sleep(2 * time.Second)

			lost := running.DeepCopy()
			lost.Status.TestGroups[0].Phase = incidentv1alpha1.ValidationPhasePending
			lost.Status.TestGroups[0].Attempts = nil
			Expect(env.Client.Status().Update(ctx, lost)).To(Succeed())

			adopted := harness.passUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
			Expect(adopted.Status.TestGroups[0].Attempts).To(ConsistOf(And(
				HaveField("ObjectName", objectName),
				HaveField("StartTime.Time", BeTemporally("==", testObject.GetCreationTimestamp().Time)),
			)))
		},
	)

	Context("with the manager", func() {
		It("runs no pass for an update of a test object that keeps its conditions, and a pass when they change",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic"))
				name, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.startController(ctx, nil)
				harness.createRequest(ctx, name, []string{nodeName}, "basic")

				Eventually(func() bool { return hasRunningAttempt(get(ctx, name)) }).Should(BeTrue())
				before, err := testenv.SettledPasses(ctx, Name)
				Expect(err).NotTo(HaveOccurred())

				objectName := lastObject(&get(ctx, name).Status.TestGroups[0])
				reportProgress(ctx, harness.namespace, objectName)

				Consistently(func() (float64, error) { return testenv.Passes(Name) }).
					WithTimeout(2 * time.Second).
					Should(Equal(before))

				harness.finish(ctx, "basic", objectName, passed)

				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, name).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			},
		)

		It("runs no pass of a running request of another trigger when the readiness of its node changes",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic"))
				name, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				criteria := loadCriteria(incidentv1alpha1.ReadinessCriterion{
					Name:       "ready-label",
					Expression: "'example.com/ready' in node.metadata.labels",
				})
				harness.startController(ctx, criteria)
				harness.createRequest(ctx, name, []string{nodeName}, "basic")

				Eventually(func() bool { return hasRunningAttempt(get(ctx, name)) }).Should(BeTrue())
				before, err := testenv.SettledPasses(ctx, Name)
				Expect(err).NotTo(HaveOccurred())

				setNodeLabel(ctx, nodeName, "example.com/ready", "true")

				Consistently(func() (float64, error) { return testenv.Passes(Name) }).
					WithTimeout(2 * time.Second).
					Should(Equal(before))
			},
		)
	})
})
