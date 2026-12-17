package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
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
func withPriority(rule v1alpha1.QuarantineRule, priority int32) v1alpha1.QuarantineRule {
	rule.Priority = priority

	return rule
}

// xidRule is the rule of the GpuXidError check of the specs, with its taint and its cordon.
func xidRule(name string, match v1alpha1.Match) v1alpha1.QuarantineRule {
	return v1alpha1.QuarantineRule{Name: name, Match: match, Cordon: true, Taint: xidTaint.DeepCopy()}
}

// recordNoValidation records that the node gets no validation, as the revalidation stage does for a node with no test.
func (s *quarantineStage) recordNoValidation(ctx context.Context, name string) {
	GinkgoHelper()

	s.recordRevalidation(ctx, name, v1alpha1.ReasonStopped, "")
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
			rule.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}
			s := newStage(ctx, quarantinePolicy(policy, rule))
			createNode(ctx, name, withLabels(map[string]string{faultLabelKey: "previous"}))
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)

			s.settle(ctx, name)

			quarantinedNode := getNode(ctx, name)
			Expect(quarantinedNode.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(quarantinedNode)).To(ConsistOf(xidTaint))
			Expect(quarantinedNode.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rules " + policy +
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
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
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
		s := newStage(ctx, quarantinePolicy(policy,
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

		// A later failure of the rule with the lower priority does not lower the value.
		setFailures(ctx, name, low, high, checkFailure("LowPriorityFault", "gpu-2", true))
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
		rule.Label = &v1alpha1.QuarantineLabel{Key: faultLabelKey, Value: "active"}
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), rule))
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
	It("holds the quarantine of the failures of two rules until both are resolved", func(ctx context.Context) {
		name := uniqueName("two-checks")
		nvlinkTaint := corev1.Taint{Key: "nvidia.com/gpu-nvlink-error", Value: "true",
			Effect: corev1.TaintEffectNoSchedule}
		nvlinkRule := v1alpha1.QuarantineRule{Name: "gpu-nvlink-errors", Priority: 8,
			Match: checkMatch("GpuNvLinkWatch"), Cordon: true, Taint: &nvlinkTaint}
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10), nvlinkRule))
		createNode(ctx, name)

		xid, nvlink := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuNvLinkWatch", "gpu-1", false)
		createIncident(ctx, name, xid, nvlink)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint, nvlinkTaint))

		setFailures(ctx, name, resolvedFailure(xid), nvlink)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(nvlink))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_DuplicateEntityEvents
	It("writes nothing when the router reports a failure of the quarantine again", func(ctx context.Context) {
		name := uniqueName("duplicate")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		quarantine := getIncident(ctx, name).Status.Quarantine

		again := failure
		again.Message = "GpuXidError on gpu-0, reported again"
		setFailures(ctx, name, again)
		before := objectVersions(ctx, name)

		s.mustPass(ctx, name)

		Expect(objectVersions(ctx, name)).To(Equal(before))
		Expect(getIncident(ctx, name).Status.Quarantine).To(Equal(quarantine))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_HealthyEventWithoutQuarantine
	It("does not quarantine the node of an Incident whose failures are resolved", func(ctx context.Context) {
		name := uniqueName("healthy")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, resolvedFailure(checkFailure("GpuXidError", "gpu-0", true)))

		s.settle(ctx, name)

		incident := getIncident(ctx, name)
		Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(BeNil())
		Expect(incident.Status.Quarantine).To(BeNil())
		Expect(incident.Finalizers).To(BeEmpty())
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_MixedHealthyUnhealthyFlapping
	It("quarantines the node again each time its failure opens again after the release", func(ctx context.Context) {
		name := uniqueName("flapping")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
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
	It("applies the taint and the cordon of the rule with the higher priority when two rules set the same taint key",
		func(ctx context.Context) {
			// A QuarantinePolicy does not allow the effect NoExecute of the NVSentinel spec, because only the drain
			// stage moves the pods of a node. The two taints here have other effects.
			name := uniqueName("taint-priority")
			lowTaint := corev1.Taint{Key: "nvidia.com/gpu-error", Value: "low", Effect: corev1.TaintEffectPreferNoSchedule}
			highTaint := corev1.Taint{Key: "nvidia.com/gpu-error", Value: "high", Effect: corev1.TaintEffectNoSchedule}
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
				v1alpha1.QuarantineRule{Name: "low-priority-rule", Priority: 5, Match: matchAll(), Taint: &lowTaint},
				v1alpha1.QuarantineRule{Name: "high-priority-rule", Priority: 10, Match: matchAll(), Taint: &highTaint,
					Cordon: true}))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("TestCheck", "gpu-0", false))

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(taintsOf(node)).To(ContainElement(highTaint))
			Expect(node.Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NonFatalEventDoesNotQuarantine
	It("does not quarantine the node of a failure that no rule matches, and records why", func(ctx context.Context) {
		name := uniqueName("not-fatal")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			withPriority(xidRule("gpu-xid-critical-errors", fatalCheckMatch("GpuXidError")), 10)))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))

		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonStopped)
		Expect(quarantinedMessage(incident)).To(Equal(
			"No rule of the QuarantinePolicies matches an open failure of the node: it is not quarantined"))
		Expect(incident.Status.Quarantine).To(BeNil())
		// The format: step 1 adds the finalizer before the decision, and keeps it while a failure is open.
		Expect(incident.Finalizers).To(ConsistOf(v1alpha1.QuarantineFinalizer))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingCordon
	It("keeps the cordon of a node that was cordoned before the quarantine", func(ctx context.Context) {
		name := uniqueName("pre-cordoned")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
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

	Context("after a restart with no QuarantinePolicy", func() {
		var (
			name    string
			failure v1alpha1.IncidentEntry
			s       *quarantineStage
		)

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("no-policy")
			policy := quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")))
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

		managedRule := func() v1alpha1.QuarantineRule {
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
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), managedRule()))
			createNode(ctx, name, withLabels(map[string]string{managedLabel: "true"}))
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_NodeRuleDoesNotMatch
		It("does not quarantine a node that the Node rule does not match", func(ctx context.Context) {
			name := uniqueName("node-rule-miss")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), managedRule()))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonStopped)
		})
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintWithoutCordon
	It("taints the node without a cordon for a rule with no cordon", func(ctx context.Context) {
		name := uniqueName("taint-only")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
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
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), cordonRule("cordon-only-rule", checkMatch("GpuXidError"))))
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
	It("writes nothing for a failure that no rule matches on a quarantined node", func(ctx context.Context) {
		name := uniqueName("no-match-join")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-only", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		xid := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, xid)
		s.settle(ctx, name)
		quarantined := getIncident(ctx, name)

		setFailures(ctx, name, xid, checkFailure("GpuMemWatch", "gpu-1", false))
		before := objectVersions(ctx, name)
		s.mustPass(ctx, name)

		Expect(objectVersions(ctx, name)).To(Equal(before))
		incident := getIncident(ctx, name)
		Expect(incident.Status.Quarantine).To(Equal(quarantined.Status.Quarantine))
		Expect(incident.Status.Conditions).To(Equal(quarantined.Status.Conditions))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_TaintOnlyThenCordonRule
	It("applies the taint of one rule and the cordon of another rule that match the same failure",
		func(ctx context.Context) {
			name, policy := uniqueName("taint-and-cordon"), uniqueName("gpu")
			s := newStage(ctx, quarantinePolicy(policy,
				withPriority(taintRule("taint-first", checkMatch("GpuXidError"), xidTaintKey, "true",
					corev1.TaintEffectNoSchedule), 5),
				withPriority(cordonRule("cordon-second", incidentMatch("incident.type == 'DeviceFailed'")), 10)))
			createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rules " + policy + "/cordon-second, " +
				policy + "/taint-first"))
			Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
			Expect(incident.Status.Quarantine.Taints).To(HaveLen(1))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_PreExistingTaint
	It("records a taint that the node already had as pre-existing, and keeps it at the release",
		func(ctx context.Context) {
			name := uniqueName("pre-tainted")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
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
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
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
	It("holds the node with an empty quarantine when the rules apply nothing to the node", func(ctx context.Context) {
		name, policy := uniqueName("nothing-applied"), uniqueName("gpu")
		operatorTaint := corev1.Taint{Key: xidTaintKey, Value: "owned-by-operator", Effect: corev1.TaintEffectNoSchedule}
		s := newStage(ctx, quarantinePolicy(policy,
			taintRule("taint-only-rule", checkMatch("GpuXidError"), xidTaintKey, "true", corev1.TaintEffectNoSchedule)))
		createNode(ctx, name, withTaints(operatorTaint))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)

		s.settle(ctx, name)

		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rules " + policy +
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
	It("applies the actions of the other rules when a rule cannot be evaluated", func(ctx context.Context) {
		// A rule that fails to evaluate does not match, and a retry cannot fix it. Thus the stage logs the error, and
		// the pass succeeds (matchActions).
		name, policy := uniqueName("broken-rule"), uniqueName("gpu")
		broken := cordonRule("broken", incidentMatch("incident.impact[3].selector.kind == 'GPU'"))
		s := newStage(ctx, quarantinePolicy(policy,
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
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rules " + policy + "/high, " + policy +
			"/low"))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/rule_label_error_test.go: TestEventMatchesAnyRule_PermanentEvaluationFailure_RecordsError
	It("does not quarantine the node when the only rule cannot be evaluated", func(ctx context.Context) {
		name := uniqueName("only-broken")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
			cordonRule("broken", incidentMatch("incident.impact[3].selector.kind == 'GPU'"))))
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonStopped)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ColdStartCompletesEventForDeletedNode
	It("writes nothing for the Incident of a node that does not exist", func(ctx context.Context) {
		name := uniqueName("no-node")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("nvlink-failure", fatalCheckMatch("GpuNvlinkWatch"))))
		createIncident(ctx, name, checkFailure("GpuNvlinkWatch", "gpu-0", true))

		s.settle(ctx, name)

		incident := getIncident(ctx, name)
		Expect(incident.Status.Conditions).To(BeEmpty())
		Expect(incident.Finalizers).To(BeEmpty())
	})
})
