package evaluator

import (
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// candidate is what the specs compare of a Candidate: the action and the entity that it acts on.
type candidate struct {
	action string
	target v1alpha1.EntitySelector
}

// candidatesOf returns the candidates of incident as the specs compare them.
func candidatesOf(incident *v1alpha1.Incident) []candidate {
	var got []candidate
	for _, c := range Candidates(incident) {
		got = append(got, candidate{action: c.Step.Action, target: c.Target})
	}

	return got
}

// rebootOfTheNode is an open failure of the node whose recovery ladder starts with a reboot of the node.
func rebootOfTheNode() v1alpha1.IncidentEntry {
	return failure(v1alpha1.IncidentTypeNodeFailed, impact(onNode(), step(v1alpha1.ScopeNode, "REBOOT")))
}

var _ = Describe("The remediation candidates of an Incident", func() {
	DescribeTable("are the open failures whose recovery ladder starts with an action, on the entity of the action",
		func(entries []v1alpha1.IncidentEntry, want []candidate) {
			Expect(candidatesOf(incidentOf(entries...))).To(Equal(want))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestShouldSkipEvent/Skip NONE action
		Entry("a first step NONE recovers nothing", []v1alpha1.IncidentEntry{
			failure(v1alpha1.IncidentTypeNodeFailed, impact(onNode(), step(v1alpha1.ScopeNode, "NONE"))),
		}, nil),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestShouldSkipEvent/Process RESTART_VM action
		Entry("a first step on the node acts on the node", []v1alpha1.IncidentEntry{
			failure(v1alpha1.IncidentTypeNodeFailed, impact(onNode(), step(v1alpha1.ScopeNode, "RESTART_VM"))),
		}, []candidate{{action: "RESTART_VM", target: onNode()}}),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestShouldSkipEvent/Process custom action with group config
		// The prototype has no configuration of the actions: a custom action is a candidate as it is.
		Entry("a custom action is a candidate as it is", []v1alpha1.IncidentEntry{
			failure(v1alpha1.IncidentTypeNodeFailed, impact(onNode(), step(v1alpha1.ScopeNode, "REPLACE_DISK"))),
		}, []candidate{{action: "REPLACE_DISK", target: onNode()}}),
		// NVSentinel: fault-remediation/pkg/common/equivalence_groups_test.go: TestGetGroupConfigForEvent_PartialDrain_SelectsSameEntity/no entities
		Entry("a failure with no impacted entity has no recovery ladder", []v1alpha1.IncidentEntry{
			failure(v1alpha1.IncidentTypeDeviceFailed),
		}, nil),
	)

	DescribeTable("are decided on the first impacted device that the drain moved the pods of",
		func(ctx SpecContext, first, second string) {
			policies := loadPolicies(ctx, policy(uniqueName("policy"), rule("all", 0, incidentMatch("true"))))
			incident := incidentOf(failure(v1alpha1.IncidentTypeDeviceFailed,
				impact(gpu(first), step(v1alpha1.ScopeDevice, "COMPONENT_RESET")),
				impact(gpu(second), step(v1alpha1.ScopeDevice, "COMPONENT_RESET"))))
			drain := &v1alpha1.DrainStatus{Devices: []v1alpha1.EntitySelector{gpu("GPU-a"), gpu("GPU-b")}}

			decision, err := policies.Decide(ctx, InsideDrain(Candidates(incident), drain), liveNode(nil))

			Expect(err).NotTo(HaveOccurred())
			Expect(decision.Stopped).To(BeFalse())
			Expect(decision.Candidate.Target).To(Equal(gpu(first)))
		},
		// NVSentinel: fault-remediation/pkg/common/equivalence_groups_test.go: TestGetGroupConfigForEvent_PartialDrain_SelectsSameEntity/two GPUs
		Entry("two GPUs", "GPU-a", "GPU-b"),
		// NVSentinel: fault-remediation/pkg/common/equivalence_groups_test.go: TestGetGroupConfigForEvent_PartialDrain_SelectsSameEntity/reversed GPUs
		Entry("the same GPUs in the other order", "GPU-b", "GPU-a"),
	)

	DescribeTable("are inside the drain when the drain moved the pods of their target",
		func(drain *v1alpha1.DrainStatus, target v1alpha1.EntitySelector, inside bool) {
			entry := rebootOfTheNode()
			candidates := []Candidate{{Entry: &entry, Step: step(v1alpha1.ScopeDevice, "COMPONENT_RESET"), Target: target}}

			kept := InsideDrain(candidates, drain)

			if inside {
				Expect(kept).To(Equal(candidates))
			} else {
				Expect(kept).To(BeEmpty())
			}

			Expect(candidates).To(HaveLen(1), "the candidates of the caller stay")
		},
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/no drain decision is not checked
		Entry("no drain decision", nil, onNode(), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/full drain covers an action on the full node
		Entry("a full drain, and an action on the node", &v1alpha1.DrainStatus{}, onNode(), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/full drain covers a scoped action
		Entry("a full drain, and an action on a device", &v1alpha1.DrainStatus{}, gpu("GPU-1"), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain covers the action on the same entity
		Entry("a partial drain, and an action on its device",
			&v1alpha1.DrainStatus{Devices: []v1alpha1.EntitySelector{gpu("GPU-1")}}, gpu("GPU-1"), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		Entry("a partial drain, and an action on the node",
			&v1alpha1.DrainStatus{Devices: []v1alpha1.EntitySelector{gpu("GPU-1")}}, onNode(), false),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on another entity
		Entry("a partial drain, and an action on another device",
			&v1alpha1.DrainStatus{Devices: []v1alpha1.EntitySelector{gpu("GPU-1")}}, gpu("GPU-2"), false),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action scoped to another entity type
		Entry("a partial drain, and an action on an entity of another kind",
			&v1alpha1.DrainStatus{Devices: []v1alpha1.EntitySelector{gpu("GPU-1")}},
			v1alpha1.EntitySelector{Kind: "NIC", Match: "GPU-1"}, false),
	)

	DescribeTable("still need the action of a Pending remediation while an open failure starts its ladder with it",
		func(entries []v1alpha1.IncidentEntry, needs bool) {
			Expect(NeedsAction(incidentOf(entries...), "REBOOT", onNode())).To(Equal(needs))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute/own fault drained
		Entry("the decided failure is open", []v1alpha1.IncidentEntry{rebootOfTheNode()}, true),
		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute/own fault cleared, and node-drainer drained its rewrite
		Entry("the decided failure is resolved and reported again", []v1alpha1.IncidentEntry{
			resolvedEntry(rebootOfTheNode()), rebootOfTheNode(),
		}, true),
		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute/own fault cleared, and a drained fault of the group has another action
		Entry("the decided failure is resolved, and another failure starts with another action", []v1alpha1.IncidentEntry{
			resolvedEntry(rebootOfTheNode()),
			failure(v1alpha1.IncidentTypeNodeDegraded, impact(onNode(), step(v1alpha1.ScopeNode, "RESTART_VM"))),
		}, false),
		// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop_test.go: TestQualifyingFault_Records_TakeTheOwnFaultOrWaitForASubstitute/own fault cleared, and the stop rule set does not match the fault that takes its place
		Entry("the decided failure is resolved, and another failure starts with the action", []v1alpha1.IncidentEntry{
			resolvedEntry(rebootOfTheNode()),
			failure(v1alpha1.IncidentTypeNodeDegraded, impact(onNode(), step(v1alpha1.ScopeNode, "REBOOT"))),
		}, true),
	)
})

var _ = Describe("The decision of the rules of the RemediationPolicies", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/nodestore_stop_test.go: TestStopCandidate_Records_KeepTheirDecision/no record
	It("stops the remediation of a failure that a stop rule matches, and names the rule", func(ctx SpecContext) {
		name := uniqueName("policy")
		policies := loadPolicies(ctx, policy(name,
			stop("hold", 0, incidentMatch("incident.type == 'NodeFailed'")),
			rule("all", 0, incidentMatch("true"))))

		decision, err := policies.Decide(ctx, Candidates(incidentOf(rebootOfTheNode())), liveNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision).To(Equal(&Decision{RuleSet: v1alpha1.RuleSetName(name, "hold"), Stopped: true}))
	})

	DescribeTable("reads policies with no rule, which remediate nothing",
		func(ctx SpecContext, policies []*v1alpha1.RemediationPolicy) {
			loaded := loadPolicies(ctx, policies...)

			decision, err := loaded.Decide(ctx, Candidates(incidentOf(rebootOfTheNode())), liveNode(nil))

			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{Stopped: true}))
		},
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/NoRuleSets_Accepted
		Entry("no policy", nil),
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/EmptyList_Accepted
		Entry("a policy with no rule", []*v1alpha1.RemediationPolicy{policy(uniqueName("empty"))}),
	)

	DescribeTable("reads the stop rules that the API server takes, and applies them",
		func(ctx SpecContext, match v1alpha1.Match, node *corev1.Node) {
			name := uniqueName("policy")
			policies := loadPolicies(ctx, policy(name, stop("hold", 100, match)))

			decision, err := policies.Decide(ctx, Candidates(incidentOf(rebootOfTheNode())), node)

			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{RuleSet: v1alpha1.RuleSetName(name, "hold"), Stopped: true}))
		},
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/NodeRules_Accepted
		Entry("a rule of the Node", nodeMatch("'example.com/remediation' in node.metadata.labels && "+
			"node.metadata.labels['example.com/remediation'] == 'off'"),
			liveNode(map[string]string{"example.com/remediation": "off"})),
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventRules_Accepted
		Entry("a rule of the failure", incidentMatch("incident.type == 'NodeFailed'"), liveNode(nil)),
	)

	DescribeTable("fails to read a rule whose expression does not compile, and names its rule set",
		func(ctx SpecContext, rules ...v1alpha1.RemediationRule) {
			name := uniqueName("policy")

			_, err := withPolicies(ctx, LoadPolicies, policy(name, rules...))

			Expect(errors.Is(err, ruleset.ErrRuleExpression)).To(BeTrue())
			Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(name, "bad"))))
			Expect(err.Error()).NotTo(ContainSubstring(v1alpha1.RuleSetName(name, "good")))
		},
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/BadExpression_ReturnsErrRuleExpression
		Entry("a rule", stop("bad", 0, incidentMatch("incident.type =="))),
		// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/SecondRuleSetInvalid_NamesThatRuleSet
		Entry("a rule after a rule that compiles", stop("good", 0, incidentMatch("incident.type == 'NodeFailed'")),
			stop("bad", 0, incidentMatch("incident.type =="))),
	)

	// NVSentinel: fault-remediation/pkg/config/rule_sets_test.go: TestValidateRuleSets/InvalidName_ReturnsErrInvalidName
	// The CRD of the RemediationPolicy validates the name of a rule, so the API server refuses the policy.
	It("cannot have a rule whose name is not a DNS label", func(ctx SpecContext) {
		err := env.Client.Create(ctx, policy(uniqueName("policy"), rule("Bad_Name", 0, incidentMatch("true"))))

		Expect(apierrors.IsInvalid(err)).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// The quarantine stage keeps the tests of each failure; the remediation stage runs them after the failures.
	It("give the tests of every rule that matches a failure, each once, in order", func(ctx SpecContext) {
		name := uniqueName("policy")
		tests := loadTests(ctx, policy(name,
			withTests(rule("dcgm-diag", 0, incidentMatch("incident.type == 'DeviceFailed'")), "dcgm-diag-test"),
			withTests(rule("dcgm-and-nccl", 0, incidentMatch("incident.type == 'DeviceFailed'")),
				"nccl-test", "dcgm-diag-test"),
			withTests(rule("dcgm-diag-memory", 0, incidentMatch("incident.type == 'NodeFailed'")),
				"dcgm-diag-memory-test"),
			rule("no-tests", 0, incidentMatch("true"))))

		entry := failure(v1alpha1.IncidentTypeDeviceFailed,
			impact(gpu("GPU-0"), step(v1alpha1.ScopeDevice, "COMPONENT_RESET")))

		Expect(tests.Matched(ctx, &entry, liveNode(nil))).To(Equal([]string{"dcgm-diag-test", "nccl-test"}))
	})
})

// resolvedEntry returns entry with the status False: the failure is resolved.
func resolvedEntry(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Status = metav1.ConditionFalse

	return entry
}
