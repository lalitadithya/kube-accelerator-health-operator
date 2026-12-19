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

// The specs of the start and the growth of a quarantine: step 2 of the pass. The quarantine section of the Incident
// takes the place of the quarantine annotations of NVSentinel. The condition Quarantined takes the place of the status
// of a health event.

const (
	xidTaintKey   = "nvidia.com/gpu-xid-error"
	faultLabelKey = "nvidia.com/gpu-fault"
)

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

// recordNoValidation records that the node passes with no validation, as the revalidation stage does for a rule that
// names no test.
func (s *quarantineStage) recordNoValidation(ctx context.Context, name string) {
	GinkgoHelper()

	s.recordRevalidation(ctx, name, v1alpha1.ReasonSucceeded, "")
}

// expectUntouched checks that the stage wrote nothing for the Incident: no condition Quarantined, no quarantine section
// and no finalizer. The Node has no cordon and no taint. A stage that its policy stops writes nothing.
func expectUntouched(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeNil())
	Expect(incident.Status.Quarantine).To(BeNil())
	Expect(incident.Finalizers).NotTo(ContainElement(v1alpha1.QuarantineFinalizer))

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeFalse())
	Expect(node.Spec.Taints).To(BeEmpty())
}

// expectReleased checks that the stage released the quarantine of the Incident.
func expectReleased(ctx context.Context, name string) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
	Expect(incident.Status.Quarantine).To(BeNil())
	Expect(incident.Finalizers).NotTo(ContainElement(v1alpha1.QuarantineFinalizer))
}

func quarantinedMessage(incident *v1alpha1.Incident) string {
	return meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined).Message
}

var _ = Describe("The quarantine of a node", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_BasicQuarantineAndUnquarantine
	It("cordons, taints and labels the node of a failure that a rule matches, and lifts all of it at the release",
		func(ctx context.Context) {
			name, policy := uniqueName("basic"), uniqueName("gpu")
			rule := withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)
			rule.Quarantine.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}
			s := newStage(ctx, pipelinePolicy(policy, rule))
			createNode(ctx, name, withLabels(map[string]string{faultLabelKey: "previous"}))
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)

			s.settle(ctx, name)

			quarantinedNode := getNode(ctx, name)
			Expect(quarantinedNode.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(quarantinedNode)).To(ConsistOf(xidTaint))
			Expect(quarantinedNode.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy +
				"/gpu-xid-critical-errors"))
			Expect(incident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))
			Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{
				Cordoned: true,
				Taints:   []v1alpha1.AppliedTaint{{Key: xidTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule}},
				Labels:   []v1alpha1.AppliedLabel{{Key: faultLabelKey, Value: "active", Priority: 10}},
			}))

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			releasedNode := getNode(ctx, name)
			Expect(releasedNode.Spec.Unschedulable).To(BeFalse())
			Expect(releasedNode.Spec.Taints).To(BeEmpty())
			// The release removes the label of the quarantine: the value from before the quarantine does not come
			// back, as in fault-quarantine.
			Expect(releasedNode.Labels).NotTo(HaveKey(faultLabelKey))
			expectReleased(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_LabelOnlyQuarantineAndUnquarantine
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
		Expect(incident.Status.Quarantine.Labels).To(ConsistOf(
			v1alpha1.AppliedLabel{Key: faultLabelKey, Value: "active"}))

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(faultLabelKey))
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_LabelPriorityPersistsAcrossQuarantineSession
	It("keeps the label value of the rule with the highest priority for the whole quarantine", func(ctx context.Context) {
		name, policy := uniqueName("label-priority"), uniqueName("gpu")
		s := newStage(ctx, pipelinePolicy(policy,
			withPriority(labelRule("low-priority-label", checkMatch("LowPriorityFault"), faultLabelKey, "degraded"), 5),
			withPriority(labelRule("high-priority-label", checkMatch("HighPriorityFault"), faultLabelKey, "critical"),
				10)))
		createNode(ctx, name)

		low := checkFailure("LowPriorityFault", "gpu-0", true)
		createIncident(ctx, name, low)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue(faultLabelKey, "degraded"))

		high := checkFailure("HighPriorityFault", "gpu-1", true)
		setFailures(ctx, name, low, high)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue(faultLabelKey, "critical"))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Labels).To(ConsistOf(
			v1alpha1.AppliedLabel{Key: faultLabelKey, Value: "critical", Priority: 10, Order: 1}))

		// When only the failures of the rule with the lower priority are open, that rule decides. It does not lower
		// the value while the quarantine holds.
		setFailures(ctx, name, low, resolvedFailure(high), checkFailure("LowPriorityFault", "gpu-2", true))
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue(faultLabelKey, "critical"))
		incident = expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Labels).To(ConsistOf(
			v1alpha1.AppliedLabel{Key: faultLabelKey, Value: "critical", Priority: 10, Order: 1}))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_EntityLevelTracking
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
	// fault-quarantine applies the actions of both rules at the start. Here the rule with the higher priority decides
	// first, and the other rule decides when the failure of the first rule ends: the quarantine grows.
	It("holds the quarantine of the failures of two rules until both are resolved", func(ctx context.Context) {
		name, policy := uniqueName("two-checks"), uniqueName("gpu")
		nvlinkTaint := corev1.Taint{Key: "nvidia.com/gpu-nvlink-error", Value: "true",
			Effect: corev1.TaintEffectNoSchedule}
		nvlinkRule := withPriority(sectionRule("gpu-nvlink-errors", checkMatch("GpuNvLinkWatch"),
			v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: &nvlinkTaint}), 8)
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
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint, nvlinkTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy + "/gpu-nvlink-errors"))

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(nvlink))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_DuplicateEntityEvents
	// The stage records only its condition again with the new generation, so the drain stage goes on. The Node and the
	// quarantine stay.
	It("changes nothing on the Node when the incident service reports a failure of the quarantine again",
		func(ctx context.Context) {
			name := uniqueName("duplicate")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			quarantine := getIncident(ctx, name).Status.Quarantine

			held := meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions, v1alpha1.ConditionQuarantined)

			again := failure
			again.Message = "GpuXidError on gpu-0, reported again"
			setFailures(ctx, name, again)
			node := getNode(ctx, name).ResourceVersion

			s.mustPass(ctx, name)

			incident := getIncident(ctx, name)
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(node))
			Expect(incident.Status.Quarantine).To(Equal(quarantine))
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", held.Reason), HaveField("Message", held.Message),
				HaveField("LastTransitionTime", held.LastTransitionTime),
				HaveField("ObservedGeneration", incident.Generation)))

			before := objectVersions(ctx, name)
			s.mustPass(ctx, name)
			Expect(objectVersions(ctx, name)).To(Equal(before), "a second pass writes nothing")
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_HealthyEventWithoutQuarantine
	// The rules read the resolved failures. The policy turns the quarantine on, so the stage records Skipped with the
	// generation, and the TTL controller can delete the Incident.
	It("does not quarantine the node of an Incident whose failures are resolved: Skipped", func(ctx context.Context) {
		name := uniqueName("healthy")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, resolvedFailure(checkFailure("GpuXidError", "gpu-0", true)))

		s.settle(ctx, name)

		incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonSkipped)
		Expect(quarantinedMessage(incident)).To(Equal("The failures of the node were resolved before the quarantine " +
			"applied"))
		Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			HaveField("ObservedGeneration", incident.Generation))
		Expect(incident.Status.Quarantine).To(BeNil())
		Expect(incident.Finalizers).To(BeEmpty())
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	})

	// A policy that does not turn the quarantine on for the resolved failures stops the pipeline: the stage writes
	// nothing.
	It("writes nothing for an Incident whose failures are resolved when no rule turns the quarantine on",
		func(ctx context.Context) {
			name := uniqueName("healthy-no-rule")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
			createNode(ctx, name)
			createIncident(ctx, name, resolvedFailure(checkFailure("GpuXidError", "gpu-0", false)))

			s.settle(ctx, name)

			expectUntouched(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MixedHealthyUnhealthyFlapping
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

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MultipleRulesetsWithPriorities
	// fault-quarantine applies the taints of both rules. Here only the rule with the higher priority decides.
	It("applies only the taint and the cordon of the rule with the higher priority when two rules set the same taint key",
		func(ctx context.Context) {
			// A PipelinePolicy does not allow the effect NoExecute of the NVSentinel spec, because only the drain
			// stage moves the pods of a node. The two taints here have other effects.
			name := uniqueName("taint-priority")
			lowTaint := corev1.Taint{Key: "nvidia.com/gpu-error", Value: "low", Effect: corev1.TaintEffectPreferNoSchedule}
			highTaint := corev1.Taint{Key: "nvidia.com/gpu-error", Value: "high", Effect: corev1.TaintEffectNoSchedule}
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(sectionRule("low-priority-rule", matchAll(),
					v1alpha1.QuarantineSection{Taint: &lowTaint}), 5),
				withPriority(sectionRule("high-priority-rule", matchAll(),
					v1alpha1.QuarantineSection{Taint: &highTaint, Cordon: &v1alpha1.Cordon{}}), 10)))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("TestCheck", "gpu-0", false))

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(highTaint))
			Expect(node.Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NonFatalEventDoesNotQuarantine
	// The pipeline stops at the quarantine: the stage writes no condition, no section and no finalizer.
	It("does not quarantine the node of a failure that no rule matches, and writes nothing", func(ctx context.Context) {
		name := uniqueName("not-fatal")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))

		s.settle(ctx, name)

		expectUntouched(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingCordon
	It("keeps the cordon of a node that was cordoned before the quarantine", func(ctx context.Context) {
		name := uniqueName("pre-cordoned")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name, cordoned)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
		Expect(incident.Status.Quarantine.CordonPreExisting).To(BeTrue())

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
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

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeAlreadyQuarantinedStillUnhealthy
		It("holds the recorded quarantine while its failure is open", func(ctx context.Context) {
			again := failure
			again.Message = "GpuXidError on gpu-0, reported again"
			setFailures(ctx, name, again)

			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine).NotTo(BeNil())
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeAlreadyQuarantinedBecomesHealthy
		It("lifts the recorded quarantine when its failure is resolved", func(ctx context.Context) {
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectReleased(ctx, name)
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
		It("quarantines a node that the Node rule matches", func(ctx context.Context) {
			name := uniqueName("node-rule")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), managedRule()))
			createNode(ctx, name, withLabels(map[string]string{managedLabel: "true"}))
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeRuleDoesNotMatch
		It("does not quarantine a node that the Node rule does not match", func(ctx context.Context) {
			name := uniqueName("node-rule-miss")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), managedRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			expectUntouched(ctx, name)
		})
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintWithoutCordon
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
		Expect(incident.Status.Quarantine.Cordoned).To(BeFalse())
		Expect(incident.Status.Quarantine.Taints).To(HaveLen(1))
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
		Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
		Expect(incident.Status.Quarantine.Taints).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_UnhealthyEventOnQuarantinedNodeNoRuleMatch
	// The stage records only its condition again with the new generation.
	It("changes nothing on the Node for a failure that no rule matches on a quarantined node",
		func(ctx context.Context) {
			name := uniqueName("no-match-join")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-only", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			xid := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)
			quarantined := getIncident(ctx, name)

			setFailures(ctx, name, xid, checkFailure("GpuMemWatch", "gpu-1", false))
			node := getNode(ctx, name).ResourceVersion
			s.mustPass(ctx, name)

			Expect(getNode(ctx, name).ResourceVersion).To(Equal(node))
			incident := getIncident(ctx, name)
			Expect(incident.Status.Quarantine).To(Equal(quarantined.Status.Quarantine))
			held := meta.FindStatusCondition(quarantined.Status.Conditions, v1alpha1.ConditionQuarantined)
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("Reason", held.Reason), HaveField("Message", held.Message),
				HaveField("ObservedGeneration", incident.Generation)))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintOnlyThenCordonRule
	// fault-quarantine applies the actions of both rules. Here the rule with the higher priority decides alone.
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
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy + "/cordon-second"))
			Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
			Expect(incident.Status.Quarantine.Taints).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingTaint
	It("records a taint that the node already had as pre-existing, and keeps it at the release",
		func(ctx context.Context) {
			name := uniqueName("pre-tainted")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, withTaints(xidTaint))
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)

			s.settle(ctx, name)

			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Taints).To(ConsistOf(v1alpha1.AppliedTaint{
				Key: xidTaintKey, Value: "true", Effect: corev1.TaintEffectNoSchedule, PreExisting: true}))

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingTaintDifferentValueIsPreserved
	It("leaves a taint of the node with the key and the effect of a rule taint and another value",
		func(ctx context.Context) {
			name := uniqueName("other-value")
			operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name, withTaints(operatorTaint))
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ConsistOf(operatorTaint))
			Expect(node.Spec.Unschedulable).To(BeTrue())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Taints).To(BeEmpty())

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
			expectReleased(ctx, name)
		})

	// The rule taint is the only action, and the node has its key and its effect with another value. The quarantine
	// holds the node with an empty section, and the release removes the section.
	It("holds the node with an empty quarantine when the rule applies nothing to the node", func(ctx context.Context) {
		name, policy := uniqueName("nothing-applied"), uniqueName("gpu")
		operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
		s := newStage(ctx, pipelinePolicy(policy,
			taintRule("taint-only-rule", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule)))
		createNode(ctx, name, withTaints(operatorTaint))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy +
			"/taint-only-rule, with no change to the node"))
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{}))
		Expect(incident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		expectReleased(ctx, name)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(operatorTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestApplyRuleActionsForEvent_EvaluationError_ContinuesToNextEvaluator
	It("applies the actions of the rule that decides when another rule cannot be evaluated", func(ctx context.Context) {
		// The rule with the highest priority decides before the broken rule: the stage does not evaluate the broken
		// rule, so the decision is sure.
		name, policy := uniqueName("broken-rule"), uniqueName("gpu")
		broken := cordonRule("broken", incidentMatch("incident.impact[3].selector.kind == 'GPU'"))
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
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy + "/high"))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestApplyRuleActionsForEvent_EvaluationError_ContinuesToNextEvaluator
	// The stage differs on purpose: fault-quarantine applies the actions of the other rules. Here the broken rule could
	// win, so the stage decides nothing, and each pass fails until the PipelinePolicies or the failures change. The
	// condition Quarantined keeps its older generation, so the stages after the quarantine wait. Step 1 reads the
	// rules for the finalizer, so the pass fails before any write.
	It("decides nothing, and fails each pass, when the rule with the highest priority cannot be evaluated",
		func(ctx context.Context) {
			name, policy := uniqueName("broken-first"), uniqueName("gpu")
			s := newStage(ctx, pipelinePolicy(policy,
				withPriority(cordonRule("broken", incidentMatch("incident.impact[3].selector.kind == 'GPU'")), 10),
				withPriority(labelRule("low", matchAll(), faultLabelKey, "degraded"), 5)))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			for range 2 {
				_, err := s.pass(ctx, name)
				Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "broken"))))
			}

			node := getNode(ctx, name)
			Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(meta.FindStatusCondition(getIncident(ctx, name).Status.Conditions,
				v1alpha1.ConditionQuarantined)).To(BeNil())
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestEventMatchesAnyRule_PermanentEvaluationFailure_RecordsError
	// fault-quarantine records the error. Here the pass fails with the error, which names the rule, and records
	// nothing: no rule decided.
	It("does not quarantine the node, and fails each pass, when the only rule cannot be evaluated",
		func(ctx context.Context) {
			name, policy := uniqueName("only-broken"), uniqueName("gpu")
			s := newStage(ctx, pipelinePolicy(policy,
				cordonRule("broken", incidentMatch("incident.impact[3].selector.kind == 'GPU'"))))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			_, err := s.pass(ctx, name)
			Expect(err).To(MatchError(ContainSubstring("failed to evaluate the rules for node " + name)))
			Expect(err).To(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy, "broken"))))

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			Expect(getIncident(ctx, name).Status.Conditions).To(BeEmpty())
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartCompletesEventForDeletedNode
	It("writes nothing for the Incident of a node that does not exist", func(ctx context.Context) {
		name := uniqueName("no-node")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))))
		createIncident(ctx, name, checkFailure("GpuNvlinkWatch", "gpu-0", true))

		s.settle(ctx, name)

		incident := getIncident(ctx, name)
		Expect(incident.Status.Conditions).To(BeEmpty())
		Expect(incident.Finalizers).To(BeEmpty())
	})
})

// The specs of the choice of the rule that decides the quarantine: the rule with the highest priority that matches an
// open failure and that has a quarantine section.
var _ = Describe("The rule that decides the quarantine", func() {
	const optOutLabel = "example.com/quarantine"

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
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy + "/gpu-xid-errors"))
	})

	It("does not shrink a quarantine that holds when a later failure matches a rule whose section has enabled false",
		func(ctx context.Context) {
			name := uniqueName("disabled-later")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				withPriority(optOutRule("hold-off", checkMatch("OptOutFault")), 10),
				xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			xid := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)
			before := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, xid, checkFailure("OptOutFault", "gpu-1", true))
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine).To(Equal(before.Status.Quarantine))
			Expect(quarantinedMessage(incident)).To(Equal(quarantinedMessage(before)))
		})
})
