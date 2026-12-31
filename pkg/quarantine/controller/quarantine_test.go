package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

const (
	// xidTaintKey is the key of the taint of xidRule.
	xidTaintKey = "nvidia.com/gpu-xid-error"
	// quarantineLabelKey is the key of the label of the quarantines of the specs.
	quarantineLabelKey = "nvidia.com/gpu-fault"
)

// xidTaint is the taint of xidRule.
var xidTaint = corev1.Taint{
	Key:    xidTaintKey,
	Value:  "true",
	Effect: corev1.TaintEffectNoSchedule,
}

// withPriority returns the rule with the priority.
func withPriority(rule incidentv1alpha1.PipelineRule, priority int32) incidentv1alpha1.PipelineRule {
	rule.Priority = priority

	return rule
}

// xidRule is the rule of the GpuXidError check of the specs, with its taint and its cordon.
func xidRule(name string, match incidentv1alpha1.Match) incidentv1alpha1.PipelineRule {
	policy := incidentv1alpha1.QuarantinePolicy{
		Cordon: &incidentv1alpha1.Cordon{Enabled: true},
		Taint:  xidTaint.DeepCopy(),
	}

	return policyRule(name, match, policy)
}

// recordNoValidation records that the node passes with no test, as the remediation stage does for a rule with none.
func (s *quarantineStage) recordNoValidation(ctx context.Context, name string) {
	GinkgoHelper()

	recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
}

// expectUntouched checks that the stage wrote no condition, status or finalizer, and that the Node has no quarantine.
func expectUntouched(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	Expect(meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(BeNil())
	Expect(incident.Status.Quarantine).To(BeNil())

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeFalse())
	Expect(node.Spec.Taints).To(BeEmpty())
}

// expectUnquarantined checks that the stage unquarantined the node of the Incident with the plan Unquarantine.
func expectUnquarantined(ctx context.Context, name string) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)
	Expect(incident.Status.Quarantine.Plan).To(HaveField("Operation", incidentv1alpha1.QuarantineOperationUnquarantine))
}

// quarantinedMessage returns the message of the condition Quarantined of the Incident.
func quarantinedMessage(incident *incidentv1alpha1.Incident) string {
	return meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined).Message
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
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/changes a label without mentioning the others
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/removes a label with an explicit null
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets spec fields
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/clears spec fields
	It("cordons, taints and labels the node of an entry that a rule matches in one Node update, and lifts all of it "+
		"at the unquarantine",
		func(ctx context.Context) {
			name, policy := uniqueName("basic"), uniqueName("gpu")
			rule := withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)
			rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "active"}
			testStage := newStage(ctx, pipelinePolicy(policy, rule))
			nodeUpdates := countUpdates(
				ctx,
				createNode(ctx, name, withLabels(map[string]string{quarantineLabelKey: "previous"})),
			)
			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)

			testStage.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(1), "the quarantine applies its parts in one Node update")

			quarantinedNode := getNode(ctx, name)
			Expect(quarantinedNode.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(quarantinedNode)).To(ConsistOf(xidTaint))
			Expect(quarantinedNode.Labels).To(HaveKeyWithValue(quarantineLabelKey, "active"))

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{
				Plan: &incidentv1alpha1.QuarantinePlan{
					Operation: incidentv1alpha1.QuarantineOperationQuarantine,
					Type:      incidentv1alpha1.IncidentTypeDeviceFailed,
					Cordon:    &incidentv1alpha1.Cordon{Enabled: true},
					Taints: []incidentv1alpha1.QuarantineTaint{{
						Key:    xidTaintKey,
						Value:  "true",
						Effect: corev1.TaintEffectNoSchedule,
					}},
					Labels: []incidentv1alpha1.QuarantineLabel{{Key: quarantineLabelKey, Value: "active"}},
				},
				Rule: rule.Name,
			}))

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)

			unquarantinedNode := getNode(ctx, name)
			Expect(unquarantinedNode.Spec.Unschedulable).To(BeFalse())
			Expect(unquarantinedNode.Spec.Taints).To(BeEmpty())
			Expect(unquarantinedNode.Labels).NotTo(HaveKey(quarantineLabelKey))
			Expect(unquarantinedNode.Labels).To(HaveKeyWithValue(corev1.LabelHostname, name), "the unquarantine keeps the other labels")
			expectUnquarantined(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_EntityLevelTracking
	It("holds the quarantine until every entry of the Incident is resolved", func(ctx context.Context) {
		name := uniqueName("entities")
		rule := withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)
		rule.Quarantine.Label = &incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "active"}
		testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), rule))
		createNode(ctx, name)

		gpu0, gpu1 := checkEntry("GpuXidError", "gpu-0", true), checkEntry("GpuXidError", "gpu-1", true)
		createIncident(ctx, name, gpu0)
		testStage.settle(ctx, name)
		setEntries(ctx, name, gpu0, gpu1)
		testStage.settle(ctx, name)
		expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

		setEntries(ctx, name, resolvedEntry(gpu0), gpu1)
		testStage.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "active"))
		expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

		setEntries(ctx, name, resolvedEntry(gpu0), resolvedEntry(gpu1))
		testStage.recordNoValidation(ctx, name)
		testStage.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Labels).NotTo(HaveKey(quarantineLabelKey))
		expectUnquarantined(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleChecksOnSameNode
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate/two faults in one write
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintWithoutCordon
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/an event that does not require a cordon does not cordon the node
	It("moves the node to the rule of the unresolved entry, which has no cordon, and lifts only the parts of the stored "+
		"planat the unquarantine",
		func(ctx context.Context) {
			name, policy := uniqueName("two-checks"), uniqueName("gpu")
			nvlinkTaint := corev1.Taint{
				Key:    "nvidia.com/gpu-nvlink-error",
				Value:  "true",
				Effect: corev1.TaintEffectNoSchedule,
			}
			nvlinkRule := withPriority(
				policyRule(
					"gpu-nvlink-errors",
					checkMatch("GpuNvLinkWatch"),
					incidentv1alpha1.QuarantinePolicy{Taint: &nvlinkTaint},
				),
				8,
			)
			testStage := newStage(ctx, pipelinePolicy(
				policy,
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10),
				nvlinkRule,
			))
			createNode(ctx, name)

			xid, nvlink := checkEntry("GpuXidError", "gpu-0", true), checkEntry("GpuNvLinkWatch", "gpu-1", false)
			createIncident(ctx, name, xid, nvlink)
			testStage.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))

			setEntries(ctx, name, resolvedEntry(xid), nvlink)
			testStage.settle(ctx, name)
			node = getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse(), "the move lifts the cordon that only the old rule has")
			Expect(taintsOf(node)).To(ConsistOf(nvlinkTaint), "the move lifts the taint that only the old plan has")

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeDeviceDegraded))

			setEntries(ctx, name, resolvedEntry(xid), resolvedEntry(nvlink))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)

			node = getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectUnquarantined(ctx, name)
			Expect(getIncident(ctx, name).Status.Quarantine.Plan).To(
				Equal(&incidentv1alpha1.QuarantinePlan{
					Operation: incidentv1alpha1.QuarantineOperationUnquarantine,
					Taints: []incidentv1alpha1.QuarantineTaint{{
						Key:    nvlinkTaint.Key,
						Value:  nvlinkTaint.Value,
						Effect: nvlinkTaint.Effect,
					}},
				}),
				"the unquarantine lifts only the parts of the stored plan",
			)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_DuplicateEntityEvents
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestBuildSessionActionUpdate/a session that already records a cordon is not cordoned again
	It("changes nothing on the Node when the incident service reports an impact of the quarantine again",
		func(ctx context.Context) {
			name := uniqueName("duplicate")
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10),
			))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)
			plan := getIncident(ctx, name).Status.Quarantine.Plan

			held := meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, incidentv1alpha1.ConditionQuarantined)

			setEntries(ctx, name, reportedAgain(entry))
			nodeVersion := getNode(ctx, name).ResourceVersion

			testStage.mustReconcile(ctx, name)

			incident := getIncident(ctx, name)
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(nodeVersion))
			Expect(incident.Status.Quarantine.Plan).To(Equal(plan))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", held.Reason),
				HaveField("Message", held.Message),
				HaveField("LastTransitionTime", held.LastTransitionTime),
				HaveField("ObservedGeneration", incident.Generation),
			))

			before := objectVersions(ctx, name)
			testStage.mustReconcile(ctx, name)
			Expect(objectVersions(ctx, name)).To(Equal(before), "a second reconcile writes nothing")
		})

	DescribeTable("writes nothing and changes no Node for an Incident with no unresolved entry that it did not quarantine",
		func(ctx context.Context, entries ...incidentv1alpha1.IncidentEntry) {
			name := uniqueName("not-quarantined")
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10),
			))
			createNode(ctx, name)
			createIncident(ctx, name, entries...)

			testStage.settle(ctx, name)

			expectUntouched(ctx, name)
		},
		Entry("an empty Incident, which the incident service creates before its first apply"),
		Entry("resolved entries that a rule quarantines", resolvedEntry(checkEntry("GpuXidError", "gpu-0", true))),
		Entry("resolved entries that no rule quarantines", resolvedEntry(checkEntry("GpuXidError", "gpu-0", false))),
	)

	Context("after a restart with no PipelinePolicy", func() {
		var (
			name      string
			entry     incidentv1alpha1.IncidentEntry
			testStage *quarantineStage
		)

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("no-policy")
			policy := pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")))
			earlier := newStage(ctx, policy)
			createNode(ctx, name)

			entry = checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			earlier.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			deleteObject(ctx, policy)
			testStage = startStage(ctx)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeAlreadyQuarantinedBecomesHealthy
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoRuleSets
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/No rule sets
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_EmptyList_ReturnsNil
		It("unquarantines the node with the parts of the stored plan, with no rule, when its entry is resolved",
			func(ctx context.Context) {
				setEntries(ctx, name, resolvedEntry(entry))
				testStage.recordNoValidation(ctx, name)

				testStage.settle(ctx, name)

				expectUnquarantined(ctx, name)
				node := getNode(ctx, name)
				Expect(node.Spec.Unschedulable).To(BeFalse())
				Expect(node.Spec.Taints).To(BeEmpty())
			})
	})

	Context("with a rule that reads the Node", func() {
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal annotation keeps that annotation and the quarantine annotation
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/label prefix keeps every label
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent annotation
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal annotation
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/label prefix
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_OneWideRule_KeepsEveryLabel
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeRuleEvaluator
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal label keeps that label and the spec
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/present label
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRuleWithMetadataAndSpecOnly
		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal label and its in guard
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HealthEventAndNodeRules_BothRead
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/All evaluators return true
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label present with value true
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=true — quarantine proceeds (only 'false' opts out)
		It("quarantines a node with the annotation and a label of the prefix that the Node rule reads, and not a node "+
			"without them",
			func(ctx context.Context) {
				const (
					teamAnnotation = "example.com/team"
					poolPrefix     = "example.com/pool-"
				)

				name, other := uniqueName("annotated"), uniqueName("not-annotated")
				rule := xidRule("annotated-pools", checkMatch("GpuXidError"))
				rule.Match.All = append(rule.Match.All, incidentv1alpha1.Rule{
					Kind: incidentv1alpha1.RuleKindNode,
					Expression: "'" + teamAnnotation + "' in node.metadata.annotations && " +
						"node.metadata.labels.exists(k, k.startsWith('" + poolPrefix + "'))",
				})
				testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), rule))
				createNode(ctx, name, withLabels(map[string]string{poolPrefix + "a": "true"}), func(node *corev1.Node) {
					node.Annotations = map[string]string{teamAnnotation: "alpha"}
				})
				createNode(ctx, other)
				createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
				createIncident(ctx, other, checkEntry("GpuXidError", "gpu-0", true))

				testStage.settle(ctx, name)
				testStage.settle(ctx, other)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
				expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
				expectUntouched(ctx, other)
			})
	})

	It("taints the node without a cordon for a rule whose cordon is not enabled, keeps the cordon in the plan, and "+
		"keeps the cordon of the node from before at the unquarantine",
		func(ctx context.Context) {
			name := uniqueName("cordon-off")
			rule := taintRule("cordon-off-rule", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule)
			rule.Quarantine.Cordon = &incidentv1alpha1.Cordon{Enabled: false}
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), rule))
			createNode(ctx, name, cordoned)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)

			testStage.settle(ctx, name)

			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Plan.Cordon).To(Equal(&incidentv1alpha1.Cordon{Enabled: false}))

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)

			unquarantined := getNode(ctx, name)
			Expect(unquarantined.Spec.Taints).To(BeEmpty())
			Expect(unquarantined.Spec.Unschedulable).To(BeTrue(), "the unquarantine lifts no cordon that the plan does not enable")
			expectUnquarantined(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintOnlyThenCordonRule
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleRulesetsWithPriorities
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HigherPriority_WinsOverEarlierInConfig
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_CordonWithoutTaint
	It("applies only the cordon of the rule with the higher priority when a taint rule matches the same entry",
		func(ctx context.Context) {
			name, policy := uniqueName("taint-and-cordon"), uniqueName("gpu")
			testStage := newStage(ctx, pipelinePolicy(
				policy,
				withPriority(
					taintRule("taint-first", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule),
					5,
				),
				withPriority(cordonRule("cordon-second", incidentMatch("incident.type == 'DeviceFailed'")), 10),
			))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

			testStage.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.Spec.Taints).To(BeEmpty())

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine.Plan).To(And(HaveField("Cordon", Not(BeNil())), HaveField("Taints", BeEmpty())))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingTaintDifferentValueIsPreserved
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/a taint already on the node with another value is dropped, not overwritten
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_NoChanges
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestTaintAndCordonNode_AlreadyTaintedCordoned
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_UntouchedNilMaps_ProduceNoPatch
	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/no change produces no patch
	It("keeps a taint with the key and the effect of the rule taint and another value, writes nothing to a Node that "+
		"has each part of the plan, and lifts a cordon from before at the unquarantine",
		func(ctx context.Context) {
			name := uniqueName("other-value")
			operatorTaint := corev1.Taint{
				Key:    xidTaintKey,
				Value:  "owned-by-operator",
				Effect: corev1.TaintEffectNoSchedule,
			}
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			created := createNode(ctx, name, cordoned, withTaints(operatorTaint))

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)

			testStage.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(operatorTaint))
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(node.ResourceVersion).To(Equal(created.ResourceVersion), "the quarantine writes nothing to the Node")
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Taints", HaveLen(1)))

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)

			unquarantined := getNode(ctx, name)
			Expect(taintsOf(unquarantined)).To(ConsistOf(operatorTaint))
			Expect(unquarantined.Spec.Unschedulable).To(
				BeFalse(),
				"the unquarantine lifts each part of the plan, also a cordon that the node had before",
			)
			expectUnquarantined(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestReconcileTaintsWithNode/the same key with another effect is a different taint and is applied
	It("adds the rule taint next to a taint with its key and another effect, and lifts only the rule taint at the "+
		"unquarantine",
		func(ctx context.Context) {
			name := uniqueName("other-effect")
			operatorTaint := corev1.Taint{
				Key:    xidTaintKey,
				Value:  "true",
				Effect: corev1.TaintEffectPreferNoSchedule,
			}
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, withTaints(operatorTaint))

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)

			testStage.settle(ctx, name)

			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint, xidTaint))

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)

			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
			expectUnquarantined(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestApplyRuleActionsForEvent_EvaluationError_ContinuesToNextEvaluator
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/ErrorAfterWinner_IsNotEvaluated
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_LabelOnlyQuarantineAndUnquarantine
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddLabel_KeepsOnlyTheNamedKey
	It("applies the actions of the rule that decides when another rule cannot be evaluated", func(ctx context.Context) {
		name, policy := uniqueName("broken-rule"), uniqueName("gpu")
		broken := cordonRule("broken", incidentMatch("incident.impact[3].entity.kind == 'GPU'"))
		testStage := newStage(ctx, pipelinePolicy(
			policy,
			withPriority(labelRule("low", matchAll(), quarantineLabelKey, "degraded"), 5),
			withPriority(broken, 7),
			withPriority(labelRule("high", matchAll(), quarantineLabelKey, "critical"), 10),
		))
		createNode(ctx, name)
		createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

		testStage.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "critical"))
		Expect(node.Spec.Unschedulable).To(BeFalse())

		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine.Plan.Labels).To(ConsistOf(
			incidentv1alpha1.QuarantineLabel{Key: quarantineLabelKey, Value: "critical"},
		))
	})

	It("keeps a held quarantine True at its old generation after a plan error of a new generation, so that the "+
		"drain waits, and records the new generation after the fix",
		func(ctx context.Context) {
			name := uniqueName("held-plan-error")
			poolMatch := incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{
				{Kind: incidentv1alpha1.RuleKindIncident, Expression: checkExpression("GpuXidError")},
				{Kind: incidentv1alpha1.RuleKindNode, Expression: `node.metadata.labels["example.com/pool"] == "gpu"`},
			}}
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("pool", poolMatch)))
			createNode(ctx, name, withLabels(map[string]string{"example.com/pool": "gpu"}))
			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			updateNode(ctx, name, func(node *corev1.Node) { delete(node.Labels, "example.com/pool") })
			setEntries(ctx, name, reportedAgain(entry))

			_, err := testStage.reconcileOnce(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the quarantine of node " + name)))

			failed := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(failed.Generation).To(BeNumerically(">", held.Generation))
			Expect(quarantined(ctx, name)).To(And(
				HaveField("ObservedGeneration", held.Generation),
				HaveField("Message", HavePrefix("Cannot plan the quarantine: ")),
			), "the held quarantine keeps the generation of its plan")
			Expect(stage.Reports(failed, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded)).To(
				BeFalse(),
				"the drain of the new generation waits",
			)
			Expect(failed.Status.Quarantine).To(Equal(held.Status.Quarantine), "the plan stays")

			updateNode(ctx, name, func(node *corev1.Node) { node.Labels["example.com/pool"] = "gpu" })
			testStage.settle(ctx, name)

			fixed := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(fixed)).To(Equal("Quarantined"))
			Expect(stage.Reports(fixed, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded)).To(
				BeTrue(),
				"the drain goes on",
			)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestEventMatchesAnyRule_PermanentEvaluationFailure_RecordsError
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorBeforeWinner_StopsTheDecision
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_EvaluationError
	It("decides nothing, fails each reconcile, and shows the error in Quarantined, when the rule with the highest "+
		"priority cannot be evaluated",
		func(ctx context.Context) {
			name, policy := uniqueName("broken-first"), uniqueName("gpu")
			testStage := newStage(ctx, pipelinePolicy(
				policy,
				withPriority(cordonRule("broken", incidentMatch("incident.impact[3].entity.kind == 'GPU'")), 10),
				withPriority(labelRule("low", matchAll(), quarantineLabelKey, "degraded"), 5),
			))
			createNode(ctx, name)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

			_, err := testStage.reconcileOnce(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the quarantine of node " + name)))
			Expect(err).To(MatchError(ContainSubstring(`rule set "broken"`)))

			failed := expectQuarantined(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress)
			Expect(quarantinedMessage(failed)).To(And(
				HavePrefix("Cannot plan the quarantine: "),
				ContainSubstring(`rule set "broken"`),
			))
			Expect(failed.Status.Quarantine).To(BeNil(), "no plan")

			_, err = testStage.reconcileOnce(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to plan the quarantine of node " + name)))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(failed.ResourceVersion), "the same error writes nothing")

			node := getNode(ctx, name)
			Expect(node.Labels).NotTo(HaveKey(quarantineLabelKey))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})
})

// The rule with the highest priority that matches an unresolved entry and has a quarantine policy decides.
var _ = Describe("The rule that decides the quarantine", func() {
	const optOutLabel = "example.com/quarantine"

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label negated
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label not present
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should be skipped - label present with value false
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=false skips quarantine
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: ADR-040 managed=false skips even if k8saas label absent
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: legacy k8saas=false skips quarantine (backwards compat)
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NonFatalEventDoesNotQuarantine
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/open fault that no rule matches
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoneMatch
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/One evaluator returns false
	It("keeps the node out of the quarantine when its policy has enabled false, and writes nothing",
		func(ctx context.Context) {
			name, other, policy := uniqueName("opted-out"), uniqueName("opted-in"), uniqueName("gpu")
			optOutMatch := incidentv1alpha1.Match{
				All: []incidentv1alpha1.Rule{{
					Kind: incidentv1alpha1.RuleKindNode,
					Expression: "'" + optOutLabel + "' in node.metadata.labels && " +
						"node.metadata.labels['" + optOutLabel + "'] == 'off'",
				}},
			}
			optOut := withPriority(optOutRule("opt-out", optOutMatch), 10)
			testStage := newStage(ctx, pipelinePolicy(policy, optOut, xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, withLabels(map[string]string{optOutLabel: "off"}))
			createNode(ctx, other)
			createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))
			createIncident(ctx, other, checkEntry("GpuXidError", "gpu-0", true))

			testStage.settle(ctx, name)
			testStage.settle(ctx, other)

			expectUntouched(ctx, name)

			Expect(getNode(ctx, other).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, other, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
		})
})

var _ = Describe("A paused response", func() {
	It("neither lifts nor repairs a quarantine, and writes nothing, until the response goes on",
		func(ctx context.Context) {
			name := uniqueName("paused-quarantine")
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)

			setPaused(ctx, name, true)
			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			updateNode(ctx, name, uncordon)
			before := objectVersions(ctx, name)

			testStage.settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse(), "the reconcile repairs nothing")
			Expect(taintsOf(node)).To(ConsistOf(xidTaint), "the reconcile lifts nothing")
			Expect(node.Labels).To(HaveKeyWithValue(quarantineLabelKey, "active"))
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			setPaused(ctx, name, false)
			testStage.settle(ctx, name)

			unquarantined := getNode(ctx, name)
			Expect(unquarantined.Spec.Taints).To(BeEmpty())
			Expect(unquarantined.Labels).NotTo(HaveKey(quarantineLabelKey))
			expectUnquarantined(ctx, name)
		})
})
