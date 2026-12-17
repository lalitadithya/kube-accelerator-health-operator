package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the tests that the stage keeps while the quarantine holds the node. They replace the validation
// annotation of fault-quarantine.

// nodeWithLabel changes the Node named name: it gets the label key=value.
func nodeWithLabel(ctx context.Context, name, key, value string) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	node.Labels = map[string]string{key: value}
	Expect(env.Client.Update(ctx, node)).To(Succeed())
}

var _ = Describe("The tests of a node", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("are the tests of each rule that matches an open failure, each once, and stay after the failure ends",
		func(ctx SpecContext) {
			r := newReconciler(loadTests(ctx,
				testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag),
				testsRule("dcgm-and-nccl", checkMatch("GpuXidError"), dcgmDiag, ncclTest),
				testsRule("dcgm-diag-memory", checkMatch("GpuMemoryError"), dcgmDiag)))
			name := uniqueName("node")
			createNode(ctx, name, nil)
			xid, memory := checkFailure("GpuXidError", "GPU-0"), checkFailure("GpuMemoryError", "GPU-1")
			createIncident(ctx, name, xid)
			quarantine(ctx, name)
			pass(ctx, r, name)
			setEntries(ctx, name, xid, memory)
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag, ncclTest}))
			Expect(revalidatedOf(ctx, name)).To(BeNil(), "the revalidation has not started")

			// A test stays after its failure ends.
			setEntries(ctx, name, resolved(xid), memory)
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag, ncclTest}))
		})

	DescribeTable("are none, and the stage writes nothing",
		func(ctx SpecContext, rules []v1alpha1.RemediationRule) {
			r := newReconciler(loadTests(ctx, rules...))
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, checkFailure("GpuXidError", "GPU-0"), checkFailure("GpuMemoryError", "GPU-1"))
			quarantine(ctx, name)
			before := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
		Entry("when no RemediationPolicy names a test", nil),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
		Entry("when no rule with tests matches an open failure", []v1alpha1.RemediationRule{
			testsRule("nvlink", checkMatch("GpuNvLinkWatch"), dcgmDiag)}),
	)

	DescribeTable("are none while the quarantine does not hold the node",
		func(ctx SpecContext, prepare func(ctx context.Context, name string)) {
			r := newReconciler(loadTests(ctx, testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag)))
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, checkFailure("GpuXidError", "GPU-0"))
			prepare(ctx, name)

			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(BeEmpty())
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/no section of fault-quarantine
		Entry("no quarantine", func(context.Context, string) {}),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	// fault-quarantine discards the tests of a node that someone uncordoned. Here the quarantine stage cordons the node
	// again, so the stage keeps the tests.
	It("are kept when someone uncordons the node", func(ctx SpecContext) {
		r := newReconciler(loadTests(ctx, testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag)))
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, checkFailure("GpuXidError", "GPU-0"))
		quarantine(ctx, name)
		uncordon(ctx, name)

		pass(ctx, r, name)

		Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
	})

	// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestDerive_ValidationRuleSets_AreWalked
	It("come from rules that read the Node from the API server", func(ctx SpecContext) {
		rule := testsRule("pool", checkMatch("GpuXidError"), dcgmDiag)
		rule.Match.All = append(rule.Match.All, v1alpha1.Rule{Kind: v1alpha1.RuleKindNode,
			Expression: "'example.com/pool' in node.metadata.labels"})
		r := newReconciler(loadTests(ctx, rule))
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, checkFailure("GpuXidError", "GPU-0"))
		quarantine(ctx, name)

		pass(ctx, r, name)
		Expect(keptTests(ctx, name)).To(BeEmpty())

		nodeWithLabel(ctx, name, "example.com/pool", "training")
		pass(ctx, r, name)
		Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
	})

	DescribeTable("do not change after the revalidation started",
		func(ctx SpecContext, reason string) {
			r := newReconciler(loadTests(ctx, testsRule("nccl", checkMatch("GpuXidError"), ncclTest)))
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			incident := getIncident(ctx, name)
			Expect(stages.RecordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{Tests: []string{dcgmDiag}},
				v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, metav1.ConditionFalse, reason,
					"set by the spec"))).To(Succeed())

			// A failure opens again: the quarantine holds the node again.
			setEntries(ctx, name, nodeFailure(name, reboot), checkFailure("GpuXidError", "GPU-0"))
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
		},
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release/quarantine during the test fails the attempt
		Entry("a revalidation in progress", v1alpha1.ReasonInProgress),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEarlierEventNoLongerInStore
		Entry("a revalidation that failed", v1alpha1.ReasonFailed),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// BUG: the removal of the Cancelled condition. The end of the quarantine stops the revalidation with no record, so
	// it keeps its section and its condition. When the quarantine holds the node again, the stage goes on with the
	// recorded decision, and adds no test of the new failure. The fix: decide again when the decision is older than the
	// last change of Quarantined to True, with a new request name.
	PIt("grow again after the end of a quarantine stopped the revalidation, which keeps its condition",
		func(ctx SpecContext) {
			r := newReconciler(loadTests(ctx, testsRule("nccl", checkMatch("GpuXidError"), ncclTest)))
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			incident := getIncident(ctx, name)
			running := v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "set by the spec")
			Expect(stages.RecordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{Tests: []string{dcgmDiag}},
				running)).To(Succeed())
			// The end of the quarantine stops the revalidation with no record. Then the quarantine holds the node again.
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			quarantine(ctx, name)

			setEntries(ctx, name, nodeFailure(name, reboot), checkFailure("GpuXidError", "GPU-0"))
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag, ncclTest}))
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"set by the spec"))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestMergeQuarantineValidationHealthEventAnnotation_Concatenates
	It("merge the tests of a failure into the tests of the revalidation", func() {
		// The stage keeps each test once, sorted, and keeps the first 16 (mergeTests).
		Expect(mergeTests([]string{dcgmDiag}, []string{ncclTest})).To(Equal([]string{dcgmDiag, ncclTest}))
		Expect(mergeTests([]string{ncclTest}, []string{dcgmDiag, ncclTest})).To(Equal([]string{dcgmDiag, ncclTest}))
	})
})
