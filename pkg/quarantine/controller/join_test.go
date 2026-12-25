package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
)

var (
	// gpuFaultTaint is the taint of gpuFaultRule.
	gpuFaultTaint = corev1.Taint{
		Key:    "nvidia.com/gpu-fault",
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}
	// nicFaultTaint is the taint of nicFaultRule.
	nicFaultTaint = corev1.Taint{
		Key:    "nvidia.com/nic-fault",
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}
	// nodeFailedTaint is the taint of nodeFailedRule.
	nodeFailedTaint = corev1.Taint{
		Key:    "nvidia.com/node-failed",
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}
)

// nodeFailedRule cordons and taints the node of a NodeFailed entry.
func nodeFailedRule() incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Cordon: &incidentv1alpha1.Cordon{},
		Taint:  nodeFailedTaint.DeepCopy(),
	}

	return sectionRule("node-failed", incidentMatch("incident.type == 'NodeFailed'"), section)
}

// gpuFaultRule taints the node of a GpuFault entry, and does not cordon it.
func gpuFaultRule() incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{Taint: gpuFaultTaint.DeepCopy()}

	return sectionRule("gpu-fault", checkMatch("GpuFault"), section)
}

// nicFaultRule cordons and taints the node of a NicFault entry, with a priority over gpuFaultRule.
func nicFaultRule() incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Cordon: &incidentv1alpha1.Cordon{},
		Taint:  nicFaultTaint.DeepCopy(),
	}

	return withPriority(sectionRule("nic-fault", checkMatch("NicFault"), section), 10)
}

var _ = Describe("An entry that joins a quarantine", func() {
	It("joins in one Node update, and the circuit breakers do not count the cordon that it adds",
		func(ctx context.Context) {
			name, other := uniqueName("join"), uniqueName("join-other")
			earlier := pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule())
			testStage := newStage(ctx, earlier)
			node := createNode(ctx, name)
			gpuEntry := checkEntry("GpuFault", "gpu-0", false)
			createIncident(ctx, name, gpuEntry)
			testStage.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

			deleteObject(ctx, earlier)

			circuitBreaker := incidentv1alpha1.CircuitBreaker{MaxQuarantinedInWindow: ptr.To(intstr.FromInt32(1))}
			policy := breakerPolicy(circuitBreaker, gpuFaultRule(), nicFaultRule())
			restarted := newStage(ctx, policy)
			createNode(ctx, other)
			nodeUpdates := countUpdates(ctx, node)

			setEntries(ctx, name, gpuEntry, checkEntry("NicFault", "gpu-1", true))
			restarted.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(1))

			joined := getNode(ctx, name)
			Expect(joined.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(joined)).To(ConsistOf(nicFaultTaint), "the escalation lifts the taint of the old plan")

			createIncident(ctx, other, checkEntry("GpuFault", "gpu-0", true))
			restarted.settle(ctx, other)
			expectQuarantined(ctx, other, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(taintsOf(getNode(ctx, other))).To(ConsistOf(gpuFaultTaint))
			Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
		})

	It("is an entry that no rule matched, which holds the quarantine, and moves the quarantine to its rule once a "+
		"rule matches it",
		func(ctx context.Context) {
			const poolLabel = "example.com/pool"

			name := uniqueName("unmatched-open")
			poolSection := incidentv1alpha1.QuarantineSection{
				Cordon: &incidentv1alpha1.Cordon{},
				Taint:  nicFaultTaint.DeepCopy(),
			}
			poolRule := sectionRule("pool-fault", incidentMatch(checkExpression("NicFault")), poolSection)
			poolRule.Match.All = append(poolRule.Match.All, incidentv1alpha1.Rule{
				Kind:       incidentv1alpha1.RuleKindNode,
				Expression: "'" + poolLabel + "' in node.metadata.labels",
			})
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
				poolRule,
			))
			createNode(ctx, name)

			xid, nic := checkEntry("GpuXidError", "gpu-0", true), checkEntry("NicFault", "gpu-1", false)
			createIncident(ctx, name, xid, nic)
			testStage.settle(ctx, name)
			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))

			setEntries(ctx, name, resolvedEntry(xid), nic)
			testStage.settle(ctx, name)
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeDeviceFailed))
			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

			updateNode(ctx, name, withLabels(map[string]string{poolLabel: "a"}))
			testStage.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))

			incident = expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeDeviceDegraded))
		})
})

var _ = Describe("An entry of another type", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_AppliesItsTaintAndCordon
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_LateCallbackAfterAJoin_StillCancelsTheSession/a fault on another GPU
	It("lifts at an escalation the parts that only the device plan has, and adds the parts of the node plan, in one "+
		"Node update, also while Remediated is InProgress",
		func(ctx context.Context) {
			name, policy := uniqueName("escalation"), uniqueName("gpu")
			testStage := newStage(ctx, pipelinePolicy(policy, fullRule(), nodeFailedRule()))
			createNode(ctx, name)

			device := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, device)
			testStage.settle(ctx, name)
			expectFullQuarantine(ctx, name)
			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)
			nodeUpdates := countUpdates(ctx, getNode(ctx, name))

			setEntries(ctx, name, device, nodeEntry("NodeRebootRequired", name))
			testStage.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(1))

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nodeFailedTaint))
			Expect(node.Labels).NotTo(HaveKey(quarantineLabelKey))

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
			Expect(incident.Status.Quarantine).To(Equal(&incidentv1alpha1.QuarantineStatus{
				Plan: &incidentv1alpha1.QuarantinePlan{
					Operation: incidentv1alpha1.QuarantineOperationQuarantine,
					Type:      incidentv1alpha1.IncidentTypeNodeFailed,
					Cordon:    &incidentv1alpha1.Cordon{},
					Taints: []incidentv1alpha1.QuarantineTaint{{
						Key:    nodeFailedTaint.Key,
						Value:  nodeFailedTaint.Value,
						Effect: nodeFailedTaint.Effect,
					}},
				},
				ObservedGeneration: incident.Generation,
				Policy:             policy,
				Rule:               incidentv1alpha1.RuleName(policy, fullRule().Name),
			}), "the quarantine keeps the rule of its admission while it holds")
		})

	It("holds the node plan at a de-escalation while Remediated is InProgress, and then moves to the device plan in "+
		"one Node update",
		func(ctx context.Context) {
			name := uniqueName("de-escalation")
			testStage := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule(), nodeFailedRule()))
			createNode(ctx, name)
			device, reboot := checkEntry("GpuXidError", "gpu-0", true), nodeEntry("NodeRebootRequired", name)
			createIncident(ctx, name, device, reboot)
			testStage.settle(ctx, name)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(held.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed))
			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)

			setEntries(ctx, name, device, resolvedEntry(reboot))
			testStage.settle(ctx, name)

			waiting := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(waiting)).To(Equal("Waiting for remediation"))
			Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan and its generation stay")

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nodeFailedTaint))
			nodeUpdates := countUpdates(ctx, node)

			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			testStage.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(1))
			expectFullQuarantine(ctx, name)
			moved := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(moved)).To(Equal("Quarantined"))
			Expect(moved.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeDeviceFailed))
			Expect(moved.Status.Quarantine.ObservedGeneration).To(Equal(moved.Generation))
		})
})

var _ = Describe("A pass with no work", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/released node
	It("writes nothing on a released node, also after a restart", func(ctx context.Context) {
		name := uniqueName("no-work")
		testStage := newStage(ctx, pipelinePolicy(
			uniqueName("gpu"),
			xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError")),
		))
		createNode(ctx, name)

		entry := checkEntry("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, entry)
		testStage.settle(ctx, name)
		setEntries(ctx, name, resolvedEntry(entry))
		testStage.recordNoValidation(ctx, name)
		testStage.settle(ctx, name)
		before := objectVersions(ctx, name)

		testStage.mustPass(ctx, name)
		testStage.mustPass(ctx, name)
		startStage(ctx).mustPass(ctx, name)

		Expect(objectVersions(ctx, name)).To(Equal(before))
	})
})

var _ = Describe("A stage whose informers lag", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/recovery after a fault uncordons the node
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a repeated recovery leaves the node in service
	It("fails a release that finds no part to lift on a Node that its informers have from before the quarantine, "+
		"writes nothing, and releases the node once its informers have the Node",
		func(ctx context.Context) {
			name := uniqueName("lagging-conflict")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
			createNode(ctx, name)
			testStage := startStageWith(ctx, frozenInformers(ctx))
			entry := checkEntry("GpuDcgmConnectivityFailure", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.mustPass(ctx, name)

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			resolved := getIncident(ctx, name)
			cordoned := getNode(ctx, name)

			_, err := testStage.pass(ctx, name)
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
			expectNoRecord(ctx, resolved)
			Expect(getNode(ctx, name)).To(And(
				HaveField("Spec.Unschedulable", BeTrue()),
				HaveField("ResourceVersion", cordoned.ResourceVersion),
			))
			expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			startStage(ctx).settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})

	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/spec change includes original resource version
	It("fails the pass whose Node update conflicts, and quarantines the node in the next pass", func(ctx context.Context) {
		name := uniqueName("conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		testStage := startStageWith(ctx, frozenInformers(ctx))
		updateNode(ctx, name, withLabels(map[string]string{"example.com/pool": "a"}))
		createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

		_, err := testStage.pass(ctx, name)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		Expect(quarantined(ctx, name)).To(BeNil())

		startStage(ctx).mustPass(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
	})
})
