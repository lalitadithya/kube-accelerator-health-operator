package validation

import (
	"context"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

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

// settledPasses waits until the passes of the controller stop for a second, and returns their number.
func settledPasses() float64 {
	GinkgoHelper()

	var settled float64

	Eventually(func(g Gomega) bool {
		first, err := testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		time.Sleep(time.Second)

		settled, err = testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		return first == settled
	}).Should(BeTrue())

	return settled
}

// The cost of the passes: the reads that a pass makes, and the events that queue a pass.
var _ = Describe("The passes of the ValidationRequests", func() {
	It("reads the request from the API server once in a pass where the test objects of two groups fail",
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
			Expect(counts.count("ValidationRequest")).To(Equal(1))
		},
	)

	It("reads no test object of an ended request again, after a pass finds none", func(ctx SpecContext) {
		harness := newHarness(ctx, runnerTest("basic"))
		name, nodeName := harness.name("vr"), harness.name("node")
		harness.createNodes(ctx, nodeName)
		harness.createRequest(ctx, name, []string{nodeName}, "basic")

		Expect(harness.run(ctx, name, harness.finishing(passed)).Status.Phase).
			To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

		counts := harness.countReads()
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

	It("starts a request on a new node with the name of a node that a running request skipped", func(ctx SpecContext) {
		harness := newHarness(ctx, runnerTest("basic"))
		first, second := harness.name("vr-a"), harness.name("vr-b")
		present, replaced := harness.name("node-a"), harness.name("node-b")
		harness.createNodes(ctx, present)
		harness.createRequest(ctx, first, []string{present, replaced}, "basic")

		running := harness.passUntil(ctx, first, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
		Expect(running.Status.Skipped).To(HaveField("Nodes", ConsistOf(replaced)))

		harness.createNodes(ctx, replaced)
		harness.createRequest(ctx, second, []string{replaced}, "basic")

		harness.passUntil(ctx, second, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
	})

	It("forgets the nodes of a request when it ends, and when someone deletes it", func(ctx SpecContext) {
		harness := newHarness(ctx, runnerTest("basic"))
		ended, deleted := harness.name("vr-a"), harness.name("vr-b")
		endedNode, deletedNode := harness.name("node-a"), harness.name("node-b")
		harness.createNodes(ctx, endedNode, deletedNode)
		harness.createRequest(ctx, ended, []string{endedNode}, "basic")
		harness.createRequest(ctx, deleted, []string{deletedNode}, "basic")

		harness.run(ctx, ended, harness.finishing(passed))
		Expect(harness.reconciler.claimOf(endedNode)).To(BeEmpty())

		harness.passUntil(ctx, deleted, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
		Expect(harness.reconciler.claimOf(deletedNode)).NotTo(BeEmpty())

		Expect(env.Client.Delete(ctx, get(ctx, deleted))).To(Succeed())
		Eventually(func() string { return get(ctx, deleted).Name }).Should(BeEmpty())

		Expect(harness.pass(ctx, deleted)).To(Succeed())
		Expect(harness.reconciler.claimOf(deletedNode)).To(BeEmpty())
	})

	Context("with the manager", func() {
		It("runs no pass of a running request of another trigger when the readiness of its node changes",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic"))
				name, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				criteria := loadCriteria(incidentv1alpha1.ReadinessCriterion{
					Name:       "ready-label",
					Expression: "'example.com/ready' in node.metadata.labels",
				})
				harness.startControllerEvery(ctx, criteria, time.Hour)
				harness.createRequest(ctx, name, []string{nodeName}, "basic")

				Eventually(func() bool { return hasRunningAttempt(get(ctx, name)) }).Should(BeTrue())
				before := settledPasses()

				setNodeLabel(ctx, nodeName, "example.com/ready", "true")

				Consistently(func() (float64, error) { return testenv.Passes(Name) }).
					WithTimeout(2 * time.Second).
					Should(Equal(before))
			},
		)

		It("runs no pass of a waiting request when the running request of its node changes but keeps the node",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic"))
				running, waiting, nodeName := harness.name("vr-a"), harness.name("vr-b"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.startControllerEvery(ctx, nil, time.Hour)
				harness.createRequest(ctx, running, []string{nodeName}, "basic")

				Eventually(func() bool { return hasRunningAttempt(get(ctx, running)) }).Should(BeTrue())

				harness.createRequest(ctx, waiting, []string{nodeName}, "basic")
				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, waiting).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhasePending))

				before := settledPasses()

				labelled := get(ctx, running)
				labelled.Labels = map[string]string{"example.com/team": "gpu"}
				Expect(env.Client.Update(ctx, labelled)).To(Succeed())

				Eventually(func() (float64, error) { return testenv.Passes(Name) }).
					Should(Equal(before + 1))
				Consistently(func() (float64, error) { return testenv.Passes(Name) }).
					WithTimeout(2*time.Second).
					Should(Equal(before+1), "the change queues the running request, and not the waiting request")
			},
		)
	})
})
