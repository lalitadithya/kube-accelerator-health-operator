package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validation/testobject"
)

// touch writes to the ValidationRequest name, as another writer does: the request gets a new resource version.
func touch(ctx context.Context, name string) {
	GinkgoHelper()

	validationRequest := get(ctx, name)
	patch := client.MergeFrom(validationRequest.DeepCopy())
	validationRequest.SetLabels(map[string]string{"touched": "true"})
	Expect(env.Client.Patch(ctx, validationRequest, patch)).To(Succeed())
}

var _ = Describe("ValidationRequest test object cleanup", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup persists completed attempts before cleanup and retries cleanup failures
	DescribeTable("persists completed attempts before cleanup and retries cleanup failures",
		func(ctx SpecContext, statusConflict bool) {
			harness := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			validationRequestName, nodeName := harness.name("vr-cleanup"), harness.name("node-cleanup")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")

			validationRequest := harness.reconcileUntil(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationPhaseRunning,
				maxReconciles,
			)
			first := validationRequest.Status.TestGroups[0]
			testName, objectName := first.Tests[0], lastObject(&first)
			harness.finish(ctx, testName, objectName, passed)

			var allowDeletion func(context.Context)

			if statusConflict {
				harness.sync(ctx)
				stale := get(ctx, validationRequestName)
				touch(ctx, validationRequestName)

				_, err := harness.reconcileOn(ctx, stale)
				Expect(err).NotTo(HaveOccurred(), "the status write of the reconcile conflicts, and writes nothing")
			} else {
				allowDeletion = harness.denyDeletion(ctx, testName, objectName)
				Expect(harness.reconcileOnce(ctx, validationRequestName)).To(Succeed())
				Expect(harness.reconcileOnce(ctx, validationRequestName)).
					To(MatchError(ContainSubstring("the spec denies the deletion")))
			}

			_, exists := harness.object(ctx, testName, objectName)
			Expect(exists).To(BeTrue(), "retain the result until status is durable")

			attempt := get(ctx, validationRequestName).Status.TestGroups[0].Attempts[0]
			if statusConflict {
				Expect(attempt.Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
				Expect(harness.reconcileOnce(ctx, validationRequestName)).To(Succeed())
			} else {
				Expect(attempt.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
				allowDeletion(ctx)
			}

			Expect(harness.reconcileOnce(ctx, validationRequestName)).To(Succeed())

			attempts := get(ctx, validationRequestName).Status.TestGroups[0].Attempts
			Expect(attempts).To(HaveLen(1))
			Expect(attempts[0].Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(attempts[0].FailureReason).To(BeEmpty())

			_, exists = harness.object(ctx, testName, objectName)
			Expect(exists).To(BeFalse())
		},
		Entry("running request with status conflict", true),
		Entry("running request with deletion failure", false),
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup does not retry a passed attempt when reconciling a stale ValidationRequest
	It("does not retry a passed attempt when reconciling a stale ValidationRequest", func(ctx SpecContext) {
		harness := newHarness(ctx, jobTest("basic", withRetries(1)))
		validationRequestName, nodeName := harness.name("vr-cleanup-stale"), harness.name("node-cleanup-stale")
		harness.createNodes(ctx, nodeName)
		harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

		validationRequest := harness.reconcileUntil(
			ctx,
			validationRequestName,
			incidentv1alpha1.ValidationPhaseRunning,
			maxReconciles,
		)
		snapshot := validationRequest.DeepCopy()
		harness.finishRunning(ctx, validationRequest, passed)
		harness.reconcileUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded, maxReconciles)

		_, err := harness.reconcileOn(ctx, snapshot)
		Expect(err).NotTo(HaveOccurred(), "the reconcile on a copy that is older than the last write ends")

		retryObjectName := testobject.AttemptObjectName(validationRequestName, snapshot.Status.TestGroups[0].Name, 2)
		_, exists := harness.object(ctx, "basic", retryObjectName)
		Expect(exists).To(BeFalse())
		Expect(get(ctx, validationRequestName).Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup cleans up a finished attempt when the next TestGroup cannot be created
	It("cleans up a finished attempt when the next TestGroup cannot be created", func(ctx SpecContext) {
		harness := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
		harness.limitJobs(ctx)
		validationRequestName, nodeName := harness.name("vr-cleanup-quota"), harness.name("node-cleanup-quota")
		harness.createNodes(ctx, nodeName)
		harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")

		validationRequest := harness.reconcileUntil(
			ctx,
			validationRequestName,
			incidentv1alpha1.ValidationPhaseRunning,
			maxReconciles,
		)
		firstObject := lastObject(group(validationRequest, "test-a", nodeName))
		harness.finish(ctx, "test-a", firstObject, passed)

		Expect(harness.reconcileOnce(ctx, validationRequestName)).To(MatchError(ContainSubstring("exceeded quota")))

		_, exists := harness.object(ctx, "test-a", firstObject)
		Expect(exists).To(BeTrue(), "the reconcile records the end of the attempt before the delete of its test object")
		Expect(group(get(ctx, validationRequestName), "test-a", nodeName).Attempts[0].Phase).
			To(Equal(incidentv1alpha1.ValidationPhaseSucceeded), "the failed start of the next group writes the end")

		Expect(harness.reconcileOnce(ctx, validationRequestName)).To(MatchError(ContainSubstring("exceeded quota")))

		_, exists = harness.object(ctx, "test-a", firstObject)
		Expect(exists).To(BeFalse())

		harness.setJobsUsed(ctx, 0)
		Eventually(func() error { return harness.reconcileOnce(ctx, validationRequestName) }).Should(Succeed())

		validationRequest = get(ctx, validationRequestName)
		Expect(group(validationRequest, "test-b", nodeName).Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup keeps the node claim until the provider delete of a timed-out attempt is accepted
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup holds the active claim until the interrupted Job disappears
	It("ends a request only after the delete of the test object of its timed-out attempt is accepted",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName := harness.name("vr-cleanup")
			nodeName := harness.name("node-cleanup")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			validationRequest := harness.reconcileUntil(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationPhaseRunning,
				maxReconciles,
			)
			objectName := lastObject(&validationRequest.Status.TestGroups[0])
			allowDeletion := harness.denyDeletion(ctx, "basic", objectName)

			started := metav1.NewTime(time.Now().Add(-time.Hour))
			validationRequest.Status.TestGroups[0].Attempts[0].StartTime = &started
			Expect(env.Client.Status().Update(ctx, validationRequest)).To(Succeed())

			Expect(harness.reconcileOnce(ctx, validationRequestName)).To(Succeed())
			Expect(get(ctx, validationRequestName).Status.TestGroups[0].Attempts[0].FailureReason).
				To(Equal(incidentv1alpha1.ValidationFailureTestTimeout))
			Expect(harness.reconcileOnce(ctx, validationRequestName)).
				To(MatchError(ContainSubstring("the spec denies the deletion")))
			Expect(get(ctx, validationRequestName).Status.Phase).To(
				Equal(incidentv1alpha1.ValidationPhaseRunning),
				"the request runs while the test object still exists",
			)

			allowDeletion(ctx)
			harness.reconcileUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseFailed, maxReconciles)

			_, exists := harness.object(ctx, "basic", objectName)
			Expect(exists).To(BeFalse())
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup holds the node when the original provider type is no longer configured
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_cleanup_test.go: ValidationRequest provider cleanup cancellation retains the claim when a running provider is missing from the configuration
	It("keeps the running attempt of a request after a restart with no loaded test, with an error, until its test is "+
		"restored",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr-restart"), harness.name("node-restart")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			running := harness.reconcileUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, maxReconciles)
			objectName := lastObject(&running.Status.TestGroups[0])

			restarted := NewReconciler(
				cached,
				informers,
				apiReader,
				loadTests(ctx),
				harness.namespace,
				&readiness.Criteria{},
			)
			harness.sync(ctx)

			reconcileRequest := reconcile.Request{NamespacedName: types.NamespacedName{Name: validationRequestName}}
			_, err := restarted.Reconcile(ctx, reconcileRequest)
			Expect(err).To(MatchError(ContainSubstring("attempt " + objectName)))

			kept := get(ctx, validationRequestName)
			Expect(kept.Status.TestGroups).To(Equal(running.Status.TestGroups), "the request keeps its running attempt")
			Expect(meta.FindStatusCondition(kept.Status.Conditions, incidentv1alpha1.ConditionValidated)).To(And(
				HaveField("Reason", incidentv1alpha1.ReasonInProgress),
				HaveField("Message", And(
					HavePrefix("The tests run: failed to execute the decision: failed to decide the running test groups"),
					ContainSubstring("attempt "+objectName),
				)),
			), "the condition shows the error of the reconcile")

			harness.finishRunning(ctx, running, passed)
			harness.reconcileUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded, maxReconciles)
		})
})
