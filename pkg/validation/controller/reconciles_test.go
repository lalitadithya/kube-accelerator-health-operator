package controller

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// requestCounts is the transport of a client of the reconciles, which counts its calls on the ValidationRequests.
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

// countedClient returns a reconcile client that reads the cache, and counts its calls on the ValidationRequests.
func countedClient() (client.Client, *requestCounts) {
	GinkgoHelper()

	counts := &requestCounts{}

	config := rest.CopyConfig(controllerConfig)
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

// readerCounts is the reader of the live API of the reconciles, which counts its reads of each kind.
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

// countReads makes the reconciles of the harness count their live reads.
func (h *harness) countReads() *readerCounts {
	counts := &readerCounts{Reader: h.reconciler.APIReader, gets: map[string]int{}}
	h.reconciler.APIReader = counts

	return counts
}

// countTestObjectReads makes the reconciles of the harness count their reads of the test objects in the cache.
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

// The cost of the reconciles: the reads that a reconcile makes, and the events that queue a reconcile.
var _ = Describe("The reconciles of the ValidationRequests", func() {
	It("reads no request from the API server in a reconcile where the test objects of two groups fail",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, first, second := harness.name("vr"), harness.name("node-a"), harness.name("node-b")
			harness.createNodes(ctx, first, second)
			harness.createRequest(ctx, name, []string{first, second}, "basic")

			running := harness.reconcileUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxReconciles)
			Expect(countPhases(running)).To(HaveKeyWithValue(incidentv1alpha1.ValidationPhaseRunning, 2))

			harness.finishRunning(ctx, running, failed)
			counts := harness.countReads()

			Expect(harness.reconcileOnce(ctx, name)).To(Succeed())
			Expect(countPhases(get(ctx, name))).To(HaveKeyWithValue(incidentv1alpha1.ValidationPhaseFailed, 2))
			Expect(counts.count("ValidationRequest")).To(BeZero(), "the version check of the reconcile is in memory")
		},
	)

	It("reads no test object of an ended request again, after a reconcile finds none", func(ctx SpecContext) {
		harness := newHarness(ctx, runnerTest("basic"))
		name, nodeName := harness.name("vr"), harness.name("node")
		harness.createNodes(ctx, nodeName)
		harness.createRequest(ctx, name, []string{nodeName}, "basic")

		Expect(harness.run(ctx, name, harness.finishing(passed)).Status.Phase).
			To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

		counts := harness.countTestObjectReads()
		harness.reconciles(ctx, name, 3)
		counts.count(testRunGVK.Kind)

		harness.reconciles(ctx, name, 2)
		Expect(counts.count(testRunGVK.Kind)).To(BeZero())
	})

	It("records the start of the tests in the one status write of a reconcile: the phase Running and the running attempts",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, first, second := harness.name("vr"), harness.name("node-a"), harness.name("node-b")
			harness.createNodes(ctx, first, second)
			harness.createRequest(ctx, name, []string{first, second}, "basic")

			Expect(harness.reconcileOnce(ctx, name)).To(Succeed())
			Expect(get(ctx, name).Status.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))

			counted, counts := countedClient()
			harness.reconciler.Client = counted

			Expect(harness.reconcileOnce(ctx, name)).To(Succeed())

			started := get(ctx, name)
			Expect(started.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
			Expect(started.Status.TestGroups).To(HaveLen(2))
			Expect(started.Status.TestGroups).To(HaveEach(HaveField(
				"Attempts",
				ConsistOf(HaveField("Phase", incidentv1alpha1.ValidationPhaseRunning)),
			)))
			Expect(counts.statusWrites.Load()).To(BeEquivalentTo(1), "the status writes of the reconcile")
		},
	)

	It("starts an attempt at the creation of its test object, also of an object that an earlier reconcile created",
		func(ctx SpecContext) {
			harness := newHarness(ctx, runnerTest("basic"))
			name, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, name, []string{nodeName}, "basic")

			running := harness.reconcileUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxReconciles)
			objectName := running.Status.TestGroups[0].Attempts[0].ObjectName
			testObject, exists := harness.object(ctx, "basic", objectName)
			Expect(exists).To(BeTrue())

			time.Sleep(2 * time.Second)

			lost := running.DeepCopy()
			lost.Status.TestGroups[0].Phase = incidentv1alpha1.ValidationPhasePending
			lost.Status.TestGroups[0].Attempts = nil
			Expect(env.Client.Status().Update(ctx, lost)).To(Succeed())

			adopted := harness.reconcileUntil(ctx, name, incidentv1alpha1.ValidationPhaseRunning, maxReconciles)
			Expect(adopted.Status.TestGroups[0].Attempts).To(ConsistOf(And(
				HaveField("ObjectName", objectName),
				HaveField("StartTime.Time", BeTemporally("==", testObject.GetCreationTimestamp().Time)),
			)))
		},
	)
})
