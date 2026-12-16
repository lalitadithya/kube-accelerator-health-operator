package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
)

// The specs of the controller in a manager, with its watches: the Incidents of the store, the Nodes and the
// ValidationRequests.

// eventuallyQuarantined waits until the controller quarantines the node, with the condition Quarantined and the
// cordon.
func eventuallyQuarantined(ctx context.Context, name string) {
	GinkgoHelper()

	Eventually(func(g Gomega) {
		incident := getIncident(ctx, name)
		g.Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeTrue())
		g.Expect(incident.Status.Quarantine).NotTo(BeNil())
		g.Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	}).Should(Succeed())
}

var _ = Describe("The controller", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartRecoversMissedFatalEvent
	It("quarantines the node of an Incident that was open before it started, and a restart writes nothing more",
		func(ctx context.Context) {
			// fault-quarantine replays the stored events at a cold start. The controller lists the Incidents when it
			// starts, so an Incident that opened while it was stopped gets its pass.
			name := uniqueName("before-start")
			rule := xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))
			rule.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "nvlink"}
			createPolicies(ctx, quarantinePolicy(uniqueName("gpu"), rule))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuNvlinkWatch", "gpu-0", true))

			stop := runController()
			eventuallyQuarantined(ctx, name)
			Eventually(func() []string { return getIncident(ctx, name).Finalizers }).Should(
				ContainElement(v1alpha1.QuarantineFinalizer))
			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "nvlink"))
			stop()

			before := objectVersions(ctx, name)
			runController()

			Consistently(func() string { return objectVersions(ctx, name) }).WithTimeout(2 * time.Second).
				Should(Equal(before))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleNodesSimultaneous
	It("quarantines the nodes of Incidents that open together", func(ctx context.Context) {
		createPolicies(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		runController()

		names := []string{uniqueName("together"), uniqueName("together"), uniqueName("together")}
		for _, name := range names {
			createNode(ctx, name)
		}

		for _, name := range names {
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		}

		for _, name := range names {
			eventuallyQuarantined(ctx, name)
			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
		}
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release/healthy control releases normally
	It("releases a node when the last unfinished ValidationRequest of the node succeeds", func(ctx context.Context) {
		name := uniqueName("released-by-request")
		createPolicies(ctx,
			quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))),
			remediationPolicy(uniqueName("gpu"), testsRule("dcgm-diag", checkMatch("GpuXidError"), "dcgm-diag-test")))
		runController()
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		eventuallyQuarantined(ctx, name)

		// The other stages: the drain, the end of the failure, the ValidationRequest of the remediation stage, and
		// the condition Revalidated, which it records once the request succeeds. The request is still running then.
		others := &quarantineStage{store: datastore.NewKubernetesStore(nil, env.Client)}
		others.recordFullDrain(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		request := others.startValidation(ctx, name, "dcgm-diag-test")
		setValidationPhase(ctx, request, v1alpha1.ValidationPhaseRunning)
		others.recordRevalidation(ctx, name, v1alpha1.ReasonSucceeded, request, "dcgm-diag-test")
		Eventually(func() string { return quarantined(ctx, name).Reason }).Should(Equal(v1alpha1.ReasonPaused))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

		// Only the ValidationRequest changes: its watch queues the Incident of the node.
		setValidationPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)

		Eventually(func(g Gomega) {
			g.Expect(quarantined(ctx, name).Reason).To(Equal(v1alpha1.ReasonUnquarantined))
			g.Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			g.Expect(getNode(ctx, name).Spec.Taints).To(BeEmpty())
		}).Should(Succeed())
	})
})
