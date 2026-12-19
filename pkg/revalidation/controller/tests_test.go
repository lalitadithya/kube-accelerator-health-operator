package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The specs of the tests that the stage keeps while the quarantine holds the node. They replace the validation
// annotation of fault-quarantine. fault-quarantine keeps the tests of every rule that matches a failure. Here the rule
// with the highest priority that has a revalidation section decides, and its decision stays.

// nodeWithLabel changes the Node named name: it gets the label key=value.
func nodeWithLabel(ctx context.Context, name, key, value string) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())

	node.Labels = map[string]string{key: value}
	Expect(env.Client.Update(ctx, node)).To(Succeed())
}

// quarantinedNode creates a Node, and its Incident with entries, quarantined: the Incident whose tests the stage
// decides.
func quarantinedNode(ctx context.Context, entries ...v1alpha1.IncidentEntry) string {
	name := uniqueName("node")
	createNode(ctx, name, nil)
	createIncident(ctx, name, entries...)
	quarantine(ctx, name)

	return name
}

var _ = Describe("The tests of a node", func() {
	xid, memory := checkFailure("GpuXidError", "GPU-0"), checkFailure("GpuMemoryError", "GPU-1")

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// fault-quarantine keeps the tests of each rule that matches. Here the first rule of equal priorities decides, and
	// the tests of the other rules do not run.
	It("are the tests of the first rule that matches an open failure, and stay after the failure ends",
		func(ctx SpecContext) {
			policy := uniqueName("policy")
			r := newReconciler(loadPolicies(ctx, policy,
				testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag),
				testsRule("dcgm-and-nccl", checkMatch("GpuXidError"), dcgmDiag, ncclTest),
				testsRule("dcgm-diag-memory", checkMatch("GpuMemoryError"), dcgmDiag)))
			name := quarantinedNode(ctx, xid)
			pass(ctx, r, name)
			setEntries(ctx, name, xid, memory)
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "dcgm-diag")))
			Expect(revalidatedOf(ctx, name)).To(BeNil(), "the revalidation has not started")

			// A test stays after its failure ends.
			setEntries(ctx, name, resolved(xid), memory)
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "dcgm-diag")))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("are only the tests of the rule with the highest priority when two failures match two rules",
		func(ctx SpecContext) {
			policy := uniqueName("policy")
			r := newReconciler(loadPolicies(ctx, policy,
				testsRule("memory", checkMatch("GpuMemoryError"), dcgmDiag),
				withPriority(testsRule("xid", checkMatch("GpuXidError"), ncclTest, dcgmDiag), 10)))
			name := quarantinedNode(ctx, memory, xid)

			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{ncclTest, dcgmDiag}), "the tests in the order of the rule")
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "xid")))
		})

	It("are replaced by the tests of a later failure whose rule has a higher priority", func(ctx SpecContext) {
		policy := uniqueName("policy")
		r := newReconciler(loadPolicies(ctx, policy,
			testsRule("memory", checkMatch("GpuMemoryError"), dcgmDiag),
			withPriority(testsRule("xid", checkMatch("GpuXidError"), ncclTest), 10)))
		name := quarantinedNode(ctx, memory)
		pass(ctx, r, name)
		Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))

		setEntries(ctx, name, memory, xid)
		pass(ctx, r, name)

		Expect(keptTests(ctx, name)).To(Equal([]string{ncclTest}))
		Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "xid")))
	})

	It("are not replaced by a rule with a lower priority, also after the failure of the first rule ends",
		func(ctx SpecContext) {
			policy := uniqueName("policy")
			r := newReconciler(loadPolicies(ctx, policy,
				testsRule("memory", checkMatch("GpuMemoryError"), dcgmDiag),
				withPriority(testsRule("xid", checkMatch("GpuXidError"), ncclTest), 10)))
			name := quarantinedNode(ctx, xid)
			pass(ctx, r, name)

			setEntries(ctx, name, xid, memory)
			before := getIncident(ctx, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion), "the stage writes nothing")

			setEntries(ctx, name, resolved(xid), memory)
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{ncclTest}))
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "xid")))
		})

	// A rule with no revalidation section is a disabled rule set of NVSentinel for this stage.
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/DisabledRuleSet_IsSkipped
	It("come from the next rule when the rule with the highest priority has no revalidation section",
		func(ctx SpecContext) {
			policy := uniqueName("policy")
			remediateOnly := v1alpha1.PipelineRule{Name: "remediate-only", Priority: 100, Match: checkMatch("GpuXidError"),
				Remediation: &v1alpha1.RemediationSection{Enabled: true}}
			r := newReconciler(loadPolicies(ctx, policy, remediateOnly,
				testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag)))
			name := quarantinedNode(ctx, xid)

			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{dcgmDiag}))
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "dcgm-diag")))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	// A rule with enabled false replaces the disabled validation of fault-quarantine for the failures that it matches.
	It("are none for a rule that turns the revalidation off, and the node gets no validation", func(ctx SpecContext) {
		policy := uniqueName("policy")
		r := newReconciler(loadPolicies(ctx, policy,
			withPriority(offRule("no-validation", checkMatch("GpuXidError")), 10),
			testsRule("dcgm-diag", checkMatch("GpuXidError"), dcgmDiag)))
		name := quarantinedNode(ctx, xid)

		pass(ctx, r, name)

		ruleSet := v1alpha1.RuleSetName(policy, "no-validation")
		Expect(getIncident(ctx, name).Status.Revalidation).To(Equal(&v1alpha1.RevalidationStatus{RuleSet: ruleSet}))

		resolveAll(ctx, name)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The rule "+ruleSet+" turns the revalidation off: the node gets no validation"))
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("are none, and the stage writes nothing",
		func(ctx SpecContext, rules []v1alpha1.PipelineRule) {
			r := newReconciler(loadTests(ctx, rules...))
			name := quarantinedNode(ctx, checkFailure("GpuXidError", "GPU-0"), checkFailure("GpuMemoryError", "GPU-1"))
			before := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
		Entry("when no rule has a revalidation section", nil),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
		Entry("when no rule with a revalidation section matches an open failure", []v1alpha1.PipelineRule{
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
		name := quarantinedNode(ctx, checkFailure("GpuXidError", "GPU-0"))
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
		name := quarantinedNode(ctx, checkFailure("GpuXidError", "GPU-0"))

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
			Expect(record(ctx, incident, Name, &v1alpha1.IncidentStatus{Revalidation: &v1alpha1.RevalidationStatus{
				RuleSet: keptRule, Tests: []string{dcgmDiag}}}, v1alpha1.StageCondition(incident,
				v1alpha1.ConditionRevalidated, metav1.ConditionFalse, reason, "set by the spec"))).To(Succeed())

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
	// recorded decision, and does not decide the tests of the new failure. The fix: decide again when the decision is
	// older than the last change of Quarantined to True, with a new request name.
	PIt("are decided again after the end of a quarantine stopped the revalidation, which keeps its condition",
		func(ctx SpecContext) {
			policy := uniqueName("policy")
			r := newReconciler(loadPolicies(ctx, policy, testsRule("nccl", checkMatch("GpuXidError"), ncclTest)))
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			incident := getIncident(ctx, name)
			running := v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "set by the spec")
			Expect(record(ctx, incident, Name, &v1alpha1.IncidentStatus{Revalidation: &v1alpha1.RevalidationStatus{
				RuleSet: keptRule, Tests: []string{dcgmDiag}}}, running)).To(Succeed())
			// The end of the quarantine stops the revalidation with no record. Then the quarantine holds the node again.
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			quarantine(ctx, name)

			setEntries(ctx, name, nodeFailure(name, reboot), checkFailure("GpuXidError", "GPU-0"))
			pass(ctx, r, name)

			Expect(keptTests(ctx, name)).To(Equal([]string{ncclTest}))
			Expect(keptRuleSet(ctx, name)).To(Equal(v1alpha1.RuleSetName(policy, "nccl")))
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"set by the spec"))
		})
})
