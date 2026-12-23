package validation

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// touch writes to the ValidationRequest name, as another writer does: the request gets a new resource version.
func touch(ctx context.Context, name string) {
	GinkgoHelper()

	vr := get(ctx, name)
	patch := client.MergeFrom(vr.DeepCopy())
	vr.SetLabels(map[string]string{"touched": "true"})
	Expect(env.Client.Patch(ctx, vr, patch)).To(Succeed())
}

var _ = Describe("ValidationRequest test resource cleanup", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup persists completed attempts before cleanup and retries cleanup failures
	DescribeTable("persists completed attempts before cleanup and retries cleanup failures",
		func(ctx SpecContext, statusConflict bool) {
			h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			vrName, nodeName := h.name("vr-cleanup"), h.name("node-cleanup")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
			first := vr.Status.TestGroups[0]
			test, objectName := first.Tests[0], lastObject(&first)
			h.finish(ctx, test, objectName, passed)

			var allowDeletion func(context.Context)

			if statusConflict {
				h.sync(ctx)
				stale := get(ctx, vrName)
				touch(ctx, vrName)

				_, err := h.passOn(ctx, stale)
				Expect(err).NotTo(HaveOccurred(), "the status write of the pass conflicts, and writes nothing")
			} else {
				allowDeletion = h.denyDeletion(ctx, test, objectName)
				Expect(h.pass(ctx, vrName)).To(Succeed())
				Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("the spec denies the deletion")))
			}

			_, exists := h.object(ctx, test, objectName)
			Expect(exists).To(BeTrue(), "retain the result until status is durable")

			vr = get(ctx, vrName)
			if statusConflict {
				Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
				Expect(h.pass(ctx, vrName)).To(Succeed())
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
		Entry("running request with status conflict", true),
		Entry("running request with deletion failure", false),
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup does not retry a passed attempt when reconciling a stale ValidationRequest
	It("does not retry a passed attempt when reconciling a stale ValidationRequest", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic", withRetries(1)))
		vrName, nodeName := h.name("vr-cleanup-stale"), h.name("node-cleanup-stale")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		snapshot := vr.DeepCopy()
		h.finishRunning(ctx, vr, passed)
		h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)

		_, err := h.passOn(ctx, snapshot)
		Expect(err).To(MatchError(ContainSubstring("is stale")))

		_, exists := h.object(ctx, "basic", attemptObjectName(vrName, snapshot.Status.TestGroups[0].Name, 2))
		Expect(exists).To(BeFalse())
		Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup does not fail a terminal request whose provider is no longer configured
	It("does not fail a terminal request whose test is no longer loaded", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic"))
		vrName, nodeName := h.name("vr-cleanup-removed"), h.name("node-cleanup-removed")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		h.finishRunning(ctx, vr, passed)
		h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)

		restarted := NewReconciler(cached, env.Client, loadTests(ctx), h.namespace, passCheckPeriod, nil)
		_, unsupported := restarted.Tests.get("basic")
		Expect(unsupported).NotTo(BeEmpty())

		h.sync(ctx)
		_, err := restarted.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: vrName}})
		Expect(err).NotTo(HaveOccurred())
		Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup cleans up a finished attempt when the next TestGroup cannot be created
	It("cleans up a finished attempt when the next TestGroup cannot be created", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
		h.limitJobs(ctx)
		vrName, nodeName := h.name("vr-cleanup-quota"), h.name("node-cleanup-quota")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		firstObject := lastObject(group(vr, "test-a", nodeName))
		h.finish(ctx, "test-a", firstObject, passed)

		Expect(h.pass(ctx, vrName)).To(Succeed())
		Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("exceeded quota")))

		_, exists := h.object(ctx, "test-a", firstObject)
		Expect(exists).To(BeFalse())
		vr = get(ctx, vrName)
		Expect(group(vr, "test-a", nodeName).Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))

		h.setJobsUsed(ctx, 0)
		Eventually(func() error { return h.pass(ctx, vrName) }).Should(Succeed())

		vr = get(ctx, vrName)
		Expect(group(vr, "test-b", nodeName).Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup keeps the node claim until the provider delete of a timed-out attempt is accepted
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup holds the active claim until the interrupted Job disappears
	It("keeps the node claim until the delete of the test resource of a timed-out attempt is accepted",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, otherName, nodeName := h.name("vr-cleanup-claim"), h.name("vr-cleanup-other"),
				h.name("node-cleanup-claim")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
			objectName := lastObject(&vr.Status.TestGroups[0])
			allowDeletion := h.denyDeletion(ctx, "basic", objectName)

			started := metav1.NewTime(time.Now().Add(-time.Hour))
			vr.Status.TestGroups[0].Attempts[0].StartTime = &started
			Expect(env.Client.Status().Update(ctx, vr)).To(Succeed())

			Expect(h.pass(ctx, vrName)).To(Succeed())
			Expect(get(ctx, vrName).Status.TestGroups[0].Attempts[0].FailureReason).
				To(Equal(v1alpha1.ValidationFailureTestTimeout))
			Expect(h.pass(ctx, vrName)).To(MatchError(ContainSubstring("the spec denies the deletion")))

			h.createRequest(ctx, otherName, []string{nodeName}, "basic")
			Expect(h.passes(ctx, otherName, 2).Status.Phase).To(Equal(v1alpha1.ValidationPhasePending),
				"the node stays claimed while the test resource still exists")

			allowDeletion(ctx)
			h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseFailed, maxPasses)

			_, exists := h.object(ctx, "basic", objectName)
			Expect(exists).To(BeFalse())
			h.passUntil(ctx, otherName, v1alpha1.ValidationPhaseRunning, maxPasses)
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup leaves a same-name foreign provider object untouched during finished attempt cleanup
	It("leaves a test resource of the same name that another request controls untouched", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic"))
		vrName, nodeName := h.name("vr-foreign"), h.name("node-foreign")
		h.createNodes(ctx, nodeName)
		h.createRequest(ctx, vrName, []string{nodeName}, "basic")

		vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
		objectName := lastObject(&vr.Status.TestGroups[0])
		h.finishRunning(ctx, vr, passed)
		vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)

		other := metav1.NewControllerRef(vr, v1alpha1.GroupVersion.WithKind("ValidationRequest"))
		other.UID = "other-request"
		replacement := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: objectName, Namespace: h.namespace,
				OwnerReferences: []metav1.OwnerReference{*other}},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "test", Image: "test-image:latest"}},
			}}},
		}
		Expect(env.Client.Create(ctx, replacement)).To(Succeed())

		Expect(h.pass(ctx, vrName)).To(Succeed())

		job, exists := h.object(ctx, "basic", objectName)
		Expect(exists).To(BeTrue())
		Expect(job.GetUID()).To(Equal(replacement.GetUID()))
		Expect(job.GetDeletionTimestamp()).To(BeNil())
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup holds the node when the original provider type is no longer configured
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup cancellation retains the claim when a running provider is missing from the configuration
	DescribeTable("holds the node of a running attempt after a restart, until the test of the attempt is restored",
		func(ctx SpecContext, restartedTests []*v1alpha1.ValidationTest) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr-restart"), h.name("node-restart")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			running := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)

			restarted := NewReconciler(cached, env.Client, loadTests(ctx, restartedTests...), h.namespace,
				passCheckPeriod, nil)
			h.sync(ctx)
			_, err := restarted.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: vrName}})
			Expect(err).To(MatchError(ContainSubstring("restore the test, or delete the request")))
			Expect(get(ctx, vrName).Status).To(Equal(running.Status), "the request keeps its running attempt")

			h.finishRunning(ctx, running, passed)
			h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, maxPasses)
		},
		Entry("a test with another kind", []*v1alpha1.ValidationTest{podTest("basic")}),
		Entry("no test", []*v1alpha1.ValidationTest{}),
	)
})
