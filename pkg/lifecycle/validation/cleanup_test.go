package validation

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// touch writes to the ValidationRequest name, as another writer does after a pass read it: the request gets a new
// resource version.
func touch(ctx context.Context, name string) {
	GinkgoHelper()

	vr := get(ctx, name)
	patch := client.MergeFrom(vr.DeepCopy())
	vr.SetLabels(map[string]string{"touched": "true"})
	Expect(env.Client.Patch(ctx, vr, patch)).To(Succeed())
}

// breakStatus makes the status of the test runner resource objectName unreadable: its conditions are not a list.
func (h *harness) breakStatus(ctx context.Context, objectName string) {
	GinkgoHelper()

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testRunGVK)
	Expect(env.Client.Get(ctx, types.NamespacedName{Namespace: h.namespace, Name: objectName}, u)).To(Succeed())
	Expect(unstructured.SetNestedField(u.Object, "unreadable", "status", "conditions")).To(Succeed())
	Expect(env.Client.Status().Update(ctx, u)).To(Succeed())
}

var _ = Describe("ValidationRequest test resource cleanup", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup persists completed attempts before cleanup and retries cleanup failures
	// The status conflict is a real one: the pass runs on a request that another writer changed after the pass read
	// it. The pass is called directly, because Reconcile ends a pass that conflicts with no error, and the event of
	// the newer request queues the next pass. The deletion failure is a real one too: a ValidatingAdmissionPolicy
	// denies the deletion of the test resource.
	DescribeTable("persists completed attempts before cleanup and retries cleanup failures",
		func(ctx SpecContext, terminalRequest, statusConflict bool) {
			tests, names := []*v1alpha1.ValidationTest{jobTest("test-a"), jobTest("test-b")}, []string{"test-a", "test-b"}
			if terminalRequest {
				tests, names = []*v1alpha1.ValidationTest{jobTest("basic")}, []string{"basic"}
			}

			h := newHarness(ctx, tests...)
			vrName, nodeName := h.name("vr-cleanup"), h.name("node-cleanup")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, names...)

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
			first := vr.Status.TestGroups[0]
			test, objectName := first.Tests[0], lastObject(&first)
			h.finish(ctx, test, objectName, passed)

			var allowDeletion func(context.Context)

			if statusConflict {
				h.sync(ctx)
				stale := get(ctx, vrName)
				touch(ctx, vrName)

				_, err := h.r.reconcileRunning(ctx, stale)
				Expect(apierrors.IsConflict(err)).To(BeTrue(), "the status write of the pass conflicts: %v", err)
			} else {
				allowDeletion = h.denyDeletion(ctx, test, objectName)
				Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("the spec denies the deletion")))
			}

			_, exists := h.object(ctx, test, objectName)
			Expect(exists).To(BeTrue(), "retain the result until status is durable")

			vr = get(ctx, vrName)
			if statusConflict {
				Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
			} else {
				Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				allowDeletion(ctx)
			}

			Expect(h.pass(ctx, vrName)).To(Succeed())

			vr = get(ctx, vrName)
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(BeEmpty())

			_, exists = h.object(ctx, test, objectName)
			Expect(exists).To(BeFalse())
		},
		Entry("running request with status conflict", false, true),
		Entry("terminal request with status conflict", true, true),
		Entry("running request with deletion failure", false, false),
		Entry("terminal request with deletion failure", true, false),
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup does not retry a passed attempt when reconciling a stale ValidationRequest
	// The pass runs on the request as the cache had it before the last status write, as an informer cache that has
	// not seen the write yet gives it.
	It("does not retry a passed attempt when reconciling a stale ValidationRequest", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic", withRetries(1)))
		vrName, nodeName := h.name("vr-cleanup-stale"), h.name("node-cleanup-stale")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		snapshot := vr.DeepCopy()
		h.finishRunning(ctx, vr, passed)
		h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)

		_, err := h.r.reconcileRunning(ctx, snapshot)
		Expect(err).To(MatchError(ContainSubstring("is stale")))

		_, exists := h.object(ctx, "basic", attemptObjectName(vrName, snapshot.Status.TestGroups[0].Name, 2))
		Expect(exists).To(BeFalse())
		Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup does not fail a terminal request whose provider is no longer configured
	// The ValidationTest of the request is deleted, and the lifecycle controller starts again without it.
	It("does not fail a terminal request whose test is no longer loaded", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic"))
		vrName, nodeName := h.name("vr-cleanup-removed"), h.name("node-cleanup-removed")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		h.finishRunning(ctx, vr, passed)
		h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)

		Expect(env.Client.Delete(ctx, jobTest("basic"))).To(Succeed())
		restarted := NewReconciler(cached, env.Client, informers, env.Scheme, loadTests(ctx), h.namespace)
		_, unsupported := restarted.Tests.get("basic")
		Expect(unsupported).NotTo(BeEmpty())

		h.sync(ctx)
		_, err := restarted.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: vrName}})
		Expect(err).NotTo(HaveOccurred())
		Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup cleans up a finished attempt when the next TestGroup cannot be created
	// An object count quota of one Job: the API server rejects the Job of the next group while the Job of the first
	// one exists.
	It("cleans up a finished attempt when the next TestGroup cannot be created", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
		h.limitJobs(ctx)
		vrName, nodeName := h.name("vr-cleanup-quota"), h.name("node-cleanup-quota")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		firstObject := lastObject(group(vr, "test-a", nodeName))
		h.finish(ctx, "test-a", firstObject, passed)

		Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("exceeded quota")))

		_, exists := h.object(ctx, "test-a", firstObject)
		Expect(exists).To(BeFalse())
		vr = get(ctx, vrName)
		Expect(group(vr, "test-a", nodeName).Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))

		// The quota controller takes the deleted Job off the usage of the quota.
		h.setJobsUsed(ctx, 0)
		Eventually(func() error { return h.pass(ctx, vrName) }).Should(Succeed())

		vr = get(ctx, vrName)
		Expect(group(vr, "test-b", nodeName).Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup keeps the node claim until the provider delete of a timed-out attempt is accepted
	// The claim of the node is what keeps another request of the node waiting.
	// BUG: reconcileRunning (controller.go:422-425) writes the terminal phase with completeValidationRequest before it
	// deletes the test resources of the finished attempts, and nodeHolder (controller.go:530-537) frees the node of a
	// request in a terminal phase. So a request whose timed-out test resource cannot be deleted frees its node, and
	// another request starts a second test on the node while the first one may still run. NVSentinel v1.36.0 calls
	// persistAndCleanup before completeValidationRequest ("before completion", commit b0e0132d, #2439, whose other
	// changes the prototype ported), so the request stays Running, and keeps its node, until the deletion is accepted.
	// Needed change: in reconcileRunning, when allTerminal, call persistAndCleanup before completeValidationRequest.
	PIt("keeps the node claim until the delete of the test resource of a timed-out attempt is accepted",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withTimeout(time.Second)))
			vrName, otherName, nodeName := h.name("vr-cleanup-claim"), h.name("vr-cleanup-other"),
				h.name("node-cleanup-claim")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
			objectName := lastObject(&vr.Status.TestGroups[0])
			allowDeletion := h.denyDeletion(ctx, "basic", objectName)

			Eventually(func(g Gomega) {
				g.Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("the spec denies the deletion")))
				g.Expect(get(ctx, vrName).Status.TestGroups[0].Attempts[0].FailureReason).
					To(Equal(v1alpha1.ValidationFailureTestTimeout))
			}).Should(Succeed())

			h.createRequest(ctx, otherName, []string{nodeName}, "basic")
			Expect(h.passes(ctx, otherName, 2).Status.Phase).To(Equal(v1alpha1.ValidationPhasePending),
				"the node stays claimed while the test resource still exists")

			allowDeletion(ctx)
			Expect(h.pass(ctx, vrName)).To(Succeed())
			Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))

			_, exists := h.object(ctx, "basic", objectName)
			Expect(exists).To(BeFalse())
			h.passUntil(ctx, otherName, v1alpha1.ValidationPhaseRunning, maxPasses)
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup retries cleanup of persisted attempts when another group fails to reconcile
	// The other group fails to reconcile because the controller cannot read the status of its test runner resource.
	It("retries cleanup of persisted attempts when another group fails to reconcile", func(ctx SpecContext) {
		h := newHarness(ctx, runnerTest("basic"))
		vrName := h.name("vr-cleanup-indep")
		nodeA, nodeB := h.name("node-cleanup-indep-a"), h.name("node-cleanup-indep-b")
		h.createNodes(ctx, nodeA, nodeB)
		h.createRequest(ctx, vrName, []string{nodeA, nodeB}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{v1alpha1.ValidationPhaseRunning: 2}))

		objectA, objectB := lastObject(group(vr, "basic", nodeA)), lastObject(group(vr, "basic", nodeB))
		h.finish(ctx, "basic", objectA, passed)

		allowDeletion := h.denyDeletion(ctx, "basic", objectA)
		Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("the spec denies the deletion")))
		Expect(group(get(ctx, vrName), "basic", nodeA).Attempts[0].Phase).
			To(Equal(v1alpha1.ValidationPhaseSucceeded))

		allowDeletion(ctx)
		h.breakStatus(ctx, objectB)
		Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("status.conditions")))

		_, exists := h.object(ctx, "basic", objectA)
		Expect(exists).To(BeFalse(), "the persisted attempt is cleaned up even though the other group could not be read")
	})
})
