package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

const (
	// xidTaintKey is the key of the taint of xidRule.
	xidTaintKey = "nvidia.com/gpu-xid-error"
	// faultLabelKey is the key of the label of the quarantines of the specs.
	faultLabelKey = "nvidia.com/gpu-fault"
)

// xidTaint is the taint of xidRule.
var xidTaint = corev1.Taint{Key: xidTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule}

// withPriority returns the rule with the priority.
func withPriority(rule v1alpha1.PipelineRule, priority int32) v1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// xidRule is the rule of the GpuXidError check of the specs, with its taint and its cordon.
func xidRule(name string, match v1alpha1.Match) v1alpha1.PipelineRule {
	return sectionRule(name, match, v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: xidTaint.DeepCopy()})
}

// recordNoValidation records that the node passes with no test, as the remediation stage does for a rule with none.
func (s *quarantineStage) recordNoValidation(ctx context.Context, name string) {
	GinkgoHelper()

	s.recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
}

// expectUntouched checks that the stage wrote no condition, section or finalizer, and that the Node has no quarantine.
func expectUntouched(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeNil())
	Expect(incident.Status.Quarantine).To(BeNil())

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeFalse())
	Expect(node.Spec.Taints).To(BeEmpty())
}

// expectReleased checks that the stage released the quarantine of the Incident with the plan Unquarantine.
func expectReleased(ctx context.Context, name string) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
	Expect(incident.Status.Quarantine.Plan).To(HaveField("Operation", v1alpha1.QuarantineOperationUnquarantine))
}

// quarantinedMessage returns the message of the condition Quarantined of the Incident.
func quarantinedMessage(incident *v1alpha1.Incident) string {
	return meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined).Message
}

var _ = Describe("The quarantine of a node", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_BasicQuarantineAndUnquarantine
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/the event's taint and cordon are added to a live session
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate/one fault
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestQuarantineNodeAndSetAnnotations
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnQuarantineNodeAndRemoveAnnotations
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialAnnotationRemoval
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_OverwriteAnnotation
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUpdateNode_CachedNode_UsesPatchAndSkipsNoOp
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint the node does not have is applied as is
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/one of two labels removed
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/every label removed
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/sole label removed
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/label added to a node that had none
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/adds a label
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/changes a label without mentioning the others
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/removes a label with an explicit null
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets a label onto a node that had none
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/projected fields remain absent
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets spec fields
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/clears spec fields
	It("cordons, taints and labels the node of a failure that a rule matches in one Node update, and lifts all of it "+
		"at the release", func(ctx context.Context) {
		name, policy := uniqueName("basic"), uniqueName("gpu")
		rule := withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)
		rule.Quarantine.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}
		s := newStage(ctx, pipelinePolicy(policy, rule))
		count := countUpdates(ctx, createNode(ctx, name, withLabels(map[string]string{faultLabelKey: "previous"})))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		Expect(count()).To(Equal(1), "the quarantine applies its parts in one Node update")
		quarantinedNode := getNode(ctx, name)
		Expect(quarantinedNode.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(quarantinedNode)).To(ConsistOf(xidTaint))
		Expect(quarantinedNode.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))

		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{
			Plan: &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationQuarantine,
				Type: v1alpha1.IncidentTypeDeviceFailed, Cordon: &v1alpha1.Cordon{},
				Taints: []v1alpha1.QuarantineTaint{{Key: xidTaintKey, Value: "true",
					Effect: corev1.TaintEffectNoSchedule}},
				Labels: []v1alpha1.QuarantineLabel{{Key: faultLabelKey, Value: "active"}}},
			ObservedGeneration: incident.Generation,
		}))

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		releasedNode := getNode(ctx, name)
		Expect(releasedNode.Spec.Unschedulable).To(BeFalse())
		Expect(releasedNode.Spec.Taints).To(BeEmpty())
		Expect(releasedNode.Labels).NotTo(HaveKey(faultLabelKey))
		Expect(releasedNode.Labels).To(HaveKeyWithValue(corev1.LabelHostname, name), "the release keeps the other labels")
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_LabelOnlyQuarantineAndUnquarantine
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddLabel_KeepsOnlyTheNamedKey
	It("labels the node for a rule that only labels, and removes the label at the release", func(ctx context.Context) {
		name := uniqueName("label-only")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			labelRule("label-only", checkMatch("LabelOnlyFault"), faultLabelKey, "active")))
		createNode(ctx, name)
		failure := checkFailure("LabelOnlyFault", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan.Labels).To(ConsistOf(
			v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}))

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(faultLabelKey))
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_EntityLevelTracking
	// NVSentinel: fault-quarantine/pkg/reconciler/cancel_retry_test.go: TestE2E_NewFault_EndsTheEarlierSessionFirst
	It("holds the quarantine until every failure of the Incident is resolved", func(ctx context.Context) {
		name := uniqueName("entities")
		rule := withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)
		rule.Quarantine.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), rule))
		createNode(ctx, name)

		gpu0, gpu1 := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuXidError", "gpu-1", true)
		createIncident(ctx, name, gpu0)
		s.settle(ctx, name)
		setFailures(ctx, name, gpu0, gpu1)
		s.settle(ctx, name)
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		setFailures(ctx, name, resolvedFailure(gpu0), gpu1)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		setFailures(ctx, name, resolvedFailure(gpu0), resolvedFailure(gpu1))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleChecksOnSameNode
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate/two faults in one write
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	It("moves the node to the rule of the open failure, which has no cordon, and lifts the parts of both rules at the "+
		"release", func(ctx context.Context) {
		name, policy := uniqueName("two-checks"), uniqueName("gpu")
		nvlinkTaint := corev1.Taint{Key: "nvidia.com/gpu-nvlink-error", Value: "true",
			Effect: corev1.TaintEffectNoSchedule}
		nvlinkRule := withPriority(sectionRule("gpu-nvlink-errors", checkMatch("GpuNvLinkWatch"),
			v1alpha1.QuarantineSection{Taint: &nvlinkTaint}), 8)
		s := newStage(ctx, pipelinePolicy(policy,
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10), nvlinkRule))
		createNode(ctx, name)

		xid, nvlink := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuNvLinkWatch", "gpu-1", false)
		createIncident(ctx, name, xid, nvlink)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))

		setFailures(ctx, name, resolvedFailure(xid), nvlink)
		s.settle(ctx, name)
		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse(), "the move lifts the cordon that only the old rule has")
		Expect(taintsOf(node)).To(ConsistOf(nvlinkTaint), "the move lifts the taint that only the old plan has")
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", v1alpha1.IncidentTypeDeviceDegraded))

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(nvlink))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
		Expect(getIncident(ctx, name).Status.Quarantine.Plan).To(Equal(&v1alpha1.QuarantinePlan{
			Operation: v1alpha1.QuarantineOperationUnquarantine, Cordon: &v1alpha1.Cordon{},
			Taints: []v1alpha1.QuarantineTaint{{Key: xidTaint.Key, Value: xidTaint.Value, Effect: xidTaint.Effect},
				{Key: nvlinkTaint.Key, Value: nvlinkTaint.Value, Effect: nvlinkTaint.Effect}},
		}), "the release lifts the parts of the rules of both failures")
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_DuplicateEntityEvents
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/a session that already records a cordon is not cordoned again
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_UnhealthyEventOnQuarantinedNodeNoRuleMatch
	It("changes nothing on the Node when the incident service reports a failure of the quarantine again",
		func(ctx context.Context) {
			name := uniqueName("duplicate")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			plan := getIncident(ctx, name).Status.Quarantine.Plan

			held := meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionQuarantined)

			setFailures(ctx, name, reportedAgain(failure))
			node := getNode(ctx, name).ResourceVersion

			s.mustPass(ctx, name)

			incident := getIncident(ctx, name)
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(node))
			Expect(incident.Status.Quarantine.Plan).To(Equal(plan))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", held.Reason), HaveField("Message", held.Message),
				HaveField("LastTransitionTime", held.LastTransitionTime),
				HaveField("ObservedGeneration", incident.Generation)))

			before := objectVersions(ctx, name)
			s.mustPass(ctx, name)
			Expect(objectVersions(ctx, name)).To(Equal(before), "a second pass writes nothing")
		})

	It("does not quarantine the node of an Incident whose failures are resolved: Unquarantined",
		func(ctx context.Context) {
			name := uniqueName("healthy")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
			createNode(ctx, name)
			createIncident(ctx, name, resolvedFailure(checkFailure("GpuXidError", "gpu-0", true)))

			s.settle(ctx, name)

			incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
			Expect(quarantinedMessage(incident)).To(Equal("Unquarantined"))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", incident.Generation))
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Operation", v1alpha1.QuarantineOperationUnquarantine))
			Expect(incident.Finalizers).To(BeEmpty())
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MixedHealthyUnhealthyFlapping
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FaultOpensAgainWhileTheCacheLags_KeepsTheNodeCordoned
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a fault after recovery quarantines the node again
	It("quarantines the node again each time its failure opens again after the release", func(ctx context.Context) {
		name := uniqueName("flapping")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, resolvedFailure(failure))

		for range 3 {
			setFailures(ctx, name, failure)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		}

		Expect(getNode(ctx, name).Spec.Taints).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NonFatalEventDoesNotQuarantine
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/open fault that no rule matches
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeRuleDoesNotMatch
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoneMatch
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/All evaluators return false
	It("does not quarantine the node of a failure that no rule matches, and writes nothing", func(ctx context.Context) {
		name := uniqueName("not-fatal")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))

		s.settle(ctx, name)

		expectUntouched(ctx, name)
	})

	Context("after a restart with no PipelinePolicy", func() {
		var (
			name    string
			failure v1alpha1.IncidentEntry
			s       *quarantineStage
		)

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("no-policy")
			policy := pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")))
			earlier := newStage(ctx, policy)
			createNode(ctx, name)
			failure = checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			earlier.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			deleteObject(ctx, policy)
			s = startStage(ctx)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeAlreadyQuarantinedBecomesHealthy
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeAlreadyQuarantinedStillUnhealthy
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoRuleSets
		// NVSentinel: commons/pkg/ruleset/metrics_test.go: TestNames_NoRuleSets_Empty
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/No rule sets
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_EmptyList_ReturnsNil
		It("holds the recorded quarantine, and writes nothing, when its failure is resolved",
			func(ctx context.Context) {
				setFailures(ctx, name, resolvedFailure(failure))
				s.recordNoValidation(ctx, name)
				resolved := getIncident(ctx, name)

				s.settle(ctx, name)

				expectNoRecord(ctx, resolved)
				node := getNode(ctx, name)
				Expect(node.Spec.Unschedulable).To(BeTrue())
				Expect(taintsOf(node)).To(ConsistOf(xidTaint))
				expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			})
	})

	Context("with a rule that reads the Node", func() {
		const managedLabel = "k8saas.nvidia.com/ManagedByNVSentinel"

		managedRule := func() v1alpha1.PipelineRule {
			rule := xidRule("managed-nodes-only", checkMatch("GpuXidError"))
			rule.Match.All = append(rule.Match.All, v1alpha1.Rule{
				Kind:       v1alpha1.RuleKindNode,
				Expression: "'" + managedLabel + "' in node.metadata.labels && node.metadata.labels['" + managedLabel + "'] == 'true'",
			})

			return rule
		}

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeRuleEvaluator
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal label keeps that label and the spec
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/present label
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRuleWithMetadataAndSpecOnly
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal label and its in guard
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HealthEventAndNodeRules_BothRead
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/All evaluators return true
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label present with value true
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed label absent — quarantine proceeds
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=true — quarantine proceeds (only 'false' opts out)
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: no opt-out labels — quarantine proceeds
		It("quarantines a node that the Node rule matches", func(ctx context.Context) {
			name := uniqueName("node-rule")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), managedRule()))
			createNode(ctx, name, withLabels(map[string]string{managedLabel: "true"}))
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal annotation keeps that annotation and the quarantine annotation
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/label prefix keeps every label
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/size of the label map keeps every label
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/computed label key keeps every label
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent annotation
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal annotation
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/label prefix
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/size of the label map
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/computed label key
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_OneWideRule_KeepsEveryLabel
		It("quarantines a node with the annotation and a label of the prefix that the Node rule reads, and not a node "+
			"without them", func(ctx context.Context) {
			const (
				teamAnnotation = "example.com/team"
				poolPrefix     = "example.com/pool-"
			)

			name, other := uniqueName("annotated"), uniqueName("not-annotated")
			rule := xidRule("annotated-pools", checkMatch("GpuXidError"))
			rule.Match.All = append(rule.Match.All, v1alpha1.Rule{Kind: v1alpha1.RuleKindNode,
				Expression: "'" + teamAnnotation + "' in node.metadata.annotations && " +
					"node.metadata.labels.exists(k, k.startsWith('" + poolPrefix + "'))"})
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), rule))
			createNode(ctx, name, withLabels(map[string]string{poolPrefix + "a": "true"}), func(node *corev1.Node) {
				node.Annotations = map[string]string{teamAnnotation: "alpha"}
			})
			createNode(ctx, other)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			createIncident(ctx, other, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)
			s.settle(ctx, other)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			expectUntouched(ctx, other)
		})
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintWithoutCordon
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/an event that does not require a cordon does not cordon the node
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_WithoutCordonRule_DoesNotCordon
	It("taints the node without a cordon for a rule with no cordon", func(ctx context.Context) {
		name := uniqueName("taint-only")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			taintRule("taint-only-rule", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule)))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		Expect(node.Spec.Unschedulable).To(BeFalse())
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan).To(And(HaveField("Cordon", BeNil()), HaveField("Taints", HaveLen(1))))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CordonWithoutTaint
	It("cordons the node without a taint for a rule with no taint", func(ctx context.Context) {
		name := uniqueName("cordon-only")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("cordon-only-rule", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Spec.Taints).To(BeEmpty())
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan).To(And(HaveField("Cordon", Not(BeNil())),
			HaveField("Taints", BeEmpty())))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintOnlyThenCordonRule
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleRulesetsWithPriorities
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HigherPriority_WinsOverEarlierInConfig
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/NegativePriority_ComesAfterDefault
	It("applies only the cordon of the rule with the higher priority when a taint rule matches the same failure",
		func(ctx context.Context) {
			name, policy := uniqueName("taint-and-cordon"), uniqueName("gpu")
			s := newStage(ctx, pipelinePolicy(policy,
				withPriority(taintRule("taint-first", checkMatch("GpuXidError"), xidTaintKey, "true",
					corev1.TaintEffectNoSchedule), 5),
				withPriority(cordonRule("cordon-second", incidentMatch("incident.type == 'DeviceFailed'")), 10)))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Spec.Taints).To(BeEmpty())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine.Plan).To(And(HaveField("Cordon", Not(BeNil())),
				HaveField("Taints", BeEmpty())))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingTaintDifferentValueIsPreserved
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_PartialTaintRemoval
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with the same value is marked pre-existing
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with another value is dropped, not overwritten
	It("keeps a taint with the key and the effect of the rule taint and another value, and lifts a cordon from before "+
		"at the release", func(ctx context.Context) {
		name := uniqueName("other-value")
		operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name, cordoned, withTaints(operatorTaint))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(taintsOf(node)).To(ConsistOf(operatorTaint))
		Expect(node.Spec.Unschedulable).To(BeTrue())
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		released := getNode(ctx, name)
		Expect(taintsOf(released)).To(ConsistOf(operatorTaint))
		Expect(released.Spec.Unschedulable).To(BeFalse(),
			"the release lifts each part of the plan, also a cordon that the node had before")
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/the same key with another effect is a different taint and is applied
	It("adds the rule taint next to a taint with its key and another effect, and lifts only the rule taint at the "+
		"release", func(ctx context.Context) {
		name := uniqueName("other-effect")
		operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "true", Effect: corev1.TaintEffectPreferNoSchedule}
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name, withTaints(operatorTaint))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint, xidTaint))

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NoChanges
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_AlreadyTaintedCordoned
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_UntouchedNilMaps_ProduceNoPatch
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/no change produces no patch
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/a nil map and an empty map are the same thing
	It("holds the node with no change when the rule applies nothing to the node", func(ctx context.Context) {
		name, policy := uniqueName("nothing-applied"), uniqueName("gpu")
		operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
		s := newStage(ctx, pipelinePolicy(policy,
			taintRule("taint-only-rule", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule)))
		node := createNode(ctx, name, withTaints(operatorTaint))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine.Plan).To(HaveField("Taints", HaveLen(1)))
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
		Expect(getNode(ctx, name).ResourceVersion).To(Equal(node.ResourceVersion), "the quarantine writes nothing "+
			"to the Node")

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		expectReleased(ctx, name)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestApplyRuleActionsForEvent_EvaluationError_ContinuesToNextEvaluator
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/ErrorAfterWinner_IsNotEvaluated
	It("applies the actions of the rule that decides when another rule cannot be "+
		"evaluated", func(ctx context.Context) {
		name, policy := uniqueName("broken-rule"), uniqueName("gpu")
		broken := cordonRule("broken", incidentMatch("incident.impact[3].entity.kind == 'GPU'"))
		s := newStage(ctx, pipelinePolicy(policy,
			withPriority(labelRule("low", matchAll(), faultLabelKey, "degraded"), 5),
			withPriority(broken, 7),
			withPriority(labelRule("high", matchAll(), faultLabelKey, "critical"), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "critical"))
		Expect(node.Spec.Unschedulable).To(BeFalse())
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine.Plan.Labels).To(ConsistOf(
			v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "critical"}))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestEventMatchesAnyRule_PermanentEvaluationFailure_RecordsError
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorBeforeWinner_StopsTheDecision
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_EvaluationError
	It("decides nothing, and fails each pass, when the rule with the highest priority cannot be evaluated",
		func(ctx context.Context) {
			name, policy := uniqueName("broken-first"), uniqueName("gpu")
			s := newStage(ctx, pipelinePolicy(policy,
				withPriority(cordonRule("broken", incidentMatch("incident.impact[3].entity.kind == 'GPU'")), 10),
				withPriority(labelRule("low", matchAll(), faultLabelKey, "degraded"), 5)))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			for range 2 {
				_, err := s.pass(ctx, name)
				Expect(err).To(MatchError(ContainSubstring("failed to plan the quarantine of node " + name)))
				Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "broken"))))
			}

			node := getNode(ctx, name)
			Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions,
				v1alpha1.ConditionQuarantined)).To(BeNil())
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartCompletesEventForDeletedNode
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NodeNotFound
	It("writes nothing for the Incident of a node that does not exist, and fails each pass", func(ctx context.Context) {
		name := uniqueName("no-node")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))))
		createIncident(ctx, name, checkFailure("GpuNvlinkWatch", "gpu-0", true))

		for range 2 {
			_, err := s.pass(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to read node " + name + " from the cache")))
		}

		incident := getIncident(ctx, name)
		Expect(incident.Status.Conditions).To(BeEmpty())
		Expect(incident.Finalizers).To(BeEmpty())
	})
})

// The rule with the highest priority that matches an open failure and has a quarantine section decides.
var _ = Describe("The rule that decides the quarantine", func() {
	const optOutLabel = "example.com/quarantine"

	// NVSentinel: fault-quarantine/pkg/nodecache/nodecache_test.go: TestTransform_NilMaps_StayNil
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label negated
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label not present
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should be skipped - label present with value false
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=false skips quarantine
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: ADR-040 managed=false skips even if k8saas label absent
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: legacy k8saas=false skips quarantine (backwards compat)
	It("keeps the node out of the quarantine when its section has enabled false, and writes nothing",
		func(ctx context.Context) {
			name, other, policy := uniqueName("opted-out"), uniqueName("opted-in"), uniqueName("gpu")
			optOut := withPriority(optOutRule("opt-out", v1alpha1.Match{All: []v1alpha1.Rule{{
				Kind: v1alpha1.RuleKindNode,
				Expression: "'" + optOutLabel + "' in node.metadata.labels && node.metadata.labels['" + optOutLabel +
					"'] == 'off'",
			}}}), 10)
			s := newStage(ctx, pipelinePolicy(policy, optOut, xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, withLabels(map[string]string{optOutLabel: "off"}))
			createNode(ctx, other)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			createIncident(ctx, other, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)
			s.settle(ctx, other)

			expectUntouched(ctx, name)

			Expect(getNode(ctx, other).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, other, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/DisabledRuleSet_IsSkipped
	It("lets the next rule decide when a rule that matches has no quarantine section", func(ctx context.Context) {
		name, policy := uniqueName("no-section"), uniqueName("gpu")
		drainOnly := v1alpha1.PipelineRule{Name: "drain-only", Priority: 10, Match: matchAll(),
			Drain: &v1alpha1.DrainSection{Enabled: true, Policies: []v1alpha1.PodPolicy{{Mode: v1alpha1.DrainModeEvict}}}}
		s := newStage(ctx, pipelinePolicy(policy, drainOnly, xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
	})
})

var _ = Describe("A paused response", func() {
	It("writes nothing and changes no Node for an open failure, and quarantines the node when the response goes on",
		func(ctx context.Context) {
			name := uniqueName("paused")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			setPaused(ctx, name, true)
			before := objectVersions(ctx, name)

			s.settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			expectUntouched(ctx, name)

			setPaused(ctx, name, false)
			s.settle(ctx, name)

			expectFullQuarantine(ctx, name)
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.ObservedGeneration).To(Equal(incident.Generation))
		})

	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NonExistentTaintRemoval
	It("neither lifts nor repairs a quarantine, and writes nothing, until the response goes on",
		func(ctx context.Context) {
			name := uniqueName("paused-quarantine")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)

			setPaused(ctx, name, true)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			updateNode(ctx, name, uncordon)
			before := objectVersions(ctx, name)

			s.settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse(), "the pass repairs nothing")
			Expect(taintsOf(node)).To(ConsistOf(xidTaint), "the pass lifts nothing")
			Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setPaused(ctx, name, false)
			s.settle(ctx, name)

			released := getNode(ctx, name)
			Expect(released.Spec.Taints).To(BeEmpty())
			Expect(released.Labels).NotTo(HaveKey(faultLabelKey))
			expectReleased(ctx, name)
		})
})
