package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

var (
	// gpuFaultTaint is the taint of gpuFaultRule.
	gpuFaultTaint = corev1.Taint{Key: "nvidia.com/gpu-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
	// nicFaultTaint is the taint of nicFaultRule.
	nicFaultTaint = corev1.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
	// nodeFailedTaint is the taint of nodeFailedRule.
	nodeFailedTaint = corev1.Taint{Key: "nvidia.com/node-failed", Value: "true", Effect: corev1.TaintEffectNoSchedule}
)

// nodeFailedRule cordons and taints the node of a NodeFailed failure.
func nodeFailedRule() v1alpha1.PipelineRule {
	return sectionRule("node-failed", incidentMatch("incident.type == 'NodeFailed'"),
		v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: nodeFailedTaint.DeepCopy()})
}

// gpuFaultRule taints the node of a GpuFault failure, and does not cordon it.
func gpuFaultRule() v1alpha1.PipelineRule {
	return sectionRule("gpu-fault", checkMatch("GpuFault"), v1alpha1.QuarantineSection{Taint: gpuFaultTaint.DeepCopy()})
}

// nicFaultRule cordons and taints the node of a NicFault failure, with a priority over gpuFaultRule.
func nicFaultRule() v1alpha1.PipelineRule {
	return withPriority(sectionRule("nic-fault", checkMatch("NicFault"),
		v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: nicFaultTaint.DeepCopy()}), 10)
}

var _ = Describe("A failure that joins a quarantine", func() {
	It("joins in one Node update, and the circuit breakers do not count the cordon that it "+
		"adds", func(ctx context.Context) {
		name, other := uniqueName("join"), uniqueName("join-other")
		earlier := pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule())
		s := newStage(ctx, earlier)
		node := createNode(ctx, name)
		gpuFault := checkFailure("GpuFault", "gpu-0", false)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		deleteObject(ctx, earlier)
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(1))},
			gpuFaultRule(), nicFaultRule())
		restarted := newStage(ctx, policy)
		createNode(ctx, other)
		count := countUpdates(ctx, node)

		setFailures(ctx, name, gpuFault, checkFailure("NicFault", "gpu-1", true))
		restarted.settle(ctx, name)

		Expect(count()).To(Equal(1))
		joined := getNode(ctx, name)
		Expect(joined.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(joined)).To(ConsistOf(nicFaultTaint), "the escalation lifts the taint of the old plan")

		createIncident(ctx, other, checkFailure("GpuFault", "gpu-0", true))
		restarted.settle(ctx, other)
		expectQuarantined(ctx, other, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(taintsOf(getNode(ctx, other))).To(ConsistOf(gpuFaultTaint))
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateClosed)))
	})

	It("is a failure that no rule matched, which holds the quarantine, and moves the quarantine to its rule once a "+
		"rule matches it", func(ctx context.Context) {
		const poolLabel = "example.com/pool"

		name := uniqueName("unmatched-open")
		poolRule := sectionRule("pool-fault", incidentMatch(checkExpression("NicFault")),
			v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: nicFaultTaint.DeepCopy()})
		poolRule.Match.All = append(poolRule.Match.All,
			v1alpha1.Rule{Kind: v1alpha1.RuleKindNode, Expression: "'" + poolLabel + "' in node.metadata.labels"})
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
			poolRule))
		createNode(ctx, name)
		xid, nic := checkFailure("GpuXidError", "gpu-0", true), checkFailure("NicFault", "gpu-1", false)
		createIncident(ctx, name, xid, nic)
		s.settle(ctx, name)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))

		setFailures(ctx, name, resolvedFailure(xid), nic)
		s.settle(ctx, name)
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", v1alpha1.IncidentTypeDeviceFailed))
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

		updateNode(ctx, name, withLabels(map[string]string{poolLabel: "a"}))
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
		incident = expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan).To(HaveField("Type", v1alpha1.IncidentTypeDeviceDegraded))
	})
})

var _ = Describe("A failure of another type", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_AppliesItsTaintAndCordon
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_LateCallbackAfterAJoin_StillCancelsTheSession/a fault on another GPU
	It("lifts at an escalation the parts that only the device plan has, and adds the parts of the node plan, in one "+
		"Node update, also while Remediated is InProgress", func(ctx context.Context) {
		name := uniqueName("escalation")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule(), nodeFailedRule()))
		createNode(ctx, name)
		device := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, device)
		s.settle(ctx, name)
		expectFullQuarantine(ctx, name)
		s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
		count := countUpdates(ctx, getNode(ctx, name))

		setFailures(ctx, name, device, nodeFailure("NodeRebootRequired", name))
		s.settle(ctx, name)

		Expect(count()).To(Equal(1))
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(nodeFailedTaint))
		Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(incident)).To(Equal("Quarantined"))
		Expect(incident.Status.Quarantine).To(Equal(&v1alpha1.QuarantineStatus{
			Plan: &v1alpha1.QuarantinePlan{Operation: v1alpha1.QuarantineOperationQuarantine,
				Type: v1alpha1.IncidentTypeNodeFailed, Cordon: &v1alpha1.Cordon{},
				Taints: []v1alpha1.QuarantineTaint{{Key: nodeFailedTaint.Key, Value: nodeFailedTaint.Value,
					Effect: nodeFailedTaint.Effect}}},
			ObservedGeneration: incident.Generation,
		}))
	})

	It("holds the node plan at a de-escalation while Remediated is InProgress, and then moves to the device plan in "+
		"one Node update", func(ctx context.Context) {
		name := uniqueName("de-escalation")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule(), nodeFailedRule()))
		createNode(ctx, name)
		device, nodeFault := checkFailure("GpuXidError", "gpu-0", true), nodeFailure("NodeRebootRequired", name)
		createIncident(ctx, name, device, nodeFault)
		s.settle(ctx, name)
		held := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(held.Status.Quarantine.Plan).To(HaveField("Type", v1alpha1.IncidentTypeNodeFailed))
		s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)

		setFailures(ctx, name, device, resolvedFailure(nodeFault))
		s.settle(ctx, name)

		waiting := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(waiting)).To(Equal("Waiting for remediation"))
		Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan and its generation stay")
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(nodeFailedTaint))
		count := countUpdates(ctx, node)

		s.recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
		s.settle(ctx, name)

		Expect(count()).To(Equal(1))
		expectFullQuarantine(ctx, name)
		moved := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedMessage(moved)).To(Equal("Quarantined"))
		Expect(moved.Status.Quarantine.Plan).To(HaveField("Type", v1alpha1.IncidentTypeDeviceFailed))
		Expect(moved.Status.Quarantine.ObservedGeneration).To(Equal(moved.Generation))
	})
})

var _ = Describe("A pass with no work", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/released node
	It("writes nothing on a released node, also after a restart", func(ctx context.Context) {
		name := uniqueName("no-work")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError"))))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)
		before := objectVersions(ctx, name)

		s.mustPass(ctx, name)
		s.mustPass(ctx, name)
		startStage(ctx).mustPass(ctx, name)

		Expect(objectVersions(ctx, name)).To(Equal(before))
	})
})

var _ = Describe("A stage whose informers lag", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/recovery after a fault uncordons the node
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a repeated recovery leaves the node in service
	It("fails a release that finds no part to lift on a Node that its informers have from before the quarantine, "+
		"writes nothing, and releases the node once its informers have the Node", func(ctx context.Context) {
		name := uniqueName("lagging-conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx))
		failure := checkFailure("GpuDcgmConnectivityFailure", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.mustPass(ctx, name)

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		resolved := getIncident(ctx, name)
		cordoned := getNode(ctx, name)

		_, err := s.pass(ctx, name)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		expectNoRecord(ctx, resolved)
		Expect(getNode(ctx, name)).To(And(HaveField("Spec.Unschedulable", BeTrue()),
			HaveField("ResourceVersion", cordoned.ResourceVersion)))
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		startStage(ctx).settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		expectReleased(ctx, name)
	})

	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/spec change includes original resource version
	It("fails the pass whose Node update conflicts, and quarantines the node in the next "+
		"pass", func(ctx context.Context) {
		name := uniqueName("conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx))
		updateNode(ctx, name, withLabels(map[string]string{"example.com/pool": "a"}))
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		_, err := s.pass(ctx, name)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		Expect(quarantined(ctx, name)).To(BeNil())

		startStage(ctx).mustPass(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})
})
