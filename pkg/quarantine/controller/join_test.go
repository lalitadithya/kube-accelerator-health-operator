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

// nicFaultRule taints the node of a NicFault failure, and cordons it for cordon, with a priority over gpuFaultRule.
func nicFaultRule(cordon bool) v1alpha1.PipelineRule {
	section := v1alpha1.QuarantineSection{Taint: nicFaultTaint.DeepCopy()}
	if cordon {
		section.Cordon = &v1alpha1.Cordon{}
	}

	return withPriority(sectionRule("nic-fault", checkMatch("NicFault"), section), 10)
}

var _ = Describe("A failure that joins a quarantine", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate/one fault
	It("starts the quarantine of the node in one Node update", func(ctx context.Context) {
		name := uniqueName("one-update")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
		count := countUpdates(ctx, createNode(ctx, name))
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		Expect(count()).To(Equal(1))
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		Expect(node.Labels).To(HaveKeyWithValue(faultLabelKey, "active"))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_MatchingFaults_QuarantineInOneNodeUpdate/two faults in one write
	It("starts the quarantine of two failures of one write of the incident service in one Node update, with the rule "+
		"that decides",
		func(ctx context.Context) {
			name := uniqueName("two-in-one")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true)))
			count := countUpdates(ctx, createNode(ctx, name))
			createIncident(ctx, name, checkFailure("GpuFault", "gpu-0", false), checkFailure("NicFault", "gpu-1", true))

			s.settle(ctx, name)

			Expect(count()).To(Equal(1))
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Plan).To(Equal(&v1alpha1.QuarantinePlan{
				Operation: v1alpha1.QuarantineOperationQuarantine, Type: v1alpha1.IncidentTypeDeviceFailed,
				Cordon: &v1alpha1.Cordon{}, Taints: []v1alpha1.QuarantineTaint{{Key: nicFaultTaint.Key,
					Value: nicFaultTaint.Value, Effect: nicFaultTaint.Effect}},
			}))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_SecondFault_JoinsInOneNodeUpdate
	It("joins in one Node update, and the circuit breakers do not count the cordon that it "+
		"adds", func(ctx context.Context) {
		name, other := uniqueName("join"), uniqueName("join-other")
		earlier := pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true))
		s := newStage(ctx, earlier)
		node := createNode(ctx, name)
		gpuFault := checkFailure("GpuFault", "gpu-0", false)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		deleteObject(ctx, earlier)
		policy := breakerPolicy(v1alpha1.CircuitBreaker{MaxQuarantinedInWindow: nodes(intstr.FromInt32(1))},
			gpuFaultRule(), nicFaultRule(true))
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

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_AppliesItsTaintAndCordon
	It("adds its taint and its cordon in place of the taint of the old plan, and the release lifts every action of "+
		"the quarantine", func(ctx context.Context) {
		name := uniqueName("later-cordon")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true)))
		createNode(ctx, name)
		gpuFault, nicFault := checkFailure("GpuFault", "gpu-0", false), checkFailure("NicFault", "gpu-1", true)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		setFailures(ctx, name, gpuFault, nicFault)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Plan).To(HaveField("Cordon", Not(BeNil())))

		setFailures(ctx, name, resolvedFailure(gpuFault), resolvedFailure(nicFault))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_WithoutCordonRule_DoesNotCordon
	It("adds its taint in place of the taint of the old plan, and no cordon, when its rule does not cordon",
		func(ctx context.Context) {
			name := uniqueName("later-no-cordon")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(false)))
			createNode(ctx, name)
			gpuFault := checkFailure("GpuFault", "gpu-0", false)
			createIncident(ctx, name, gpuFault)
			s.settle(ctx, name)

			setFailures(ctx, name, gpuFault, checkFailure("NicFault", "gpu-1", true))
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
			Expect(getIncident(ctx, name).Status.Quarantine.Plan).To(HaveField("Cordon", BeNil()))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_OpenFaultAtARelease_QuarantinesWhenALabelMatchesIt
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
	DescribeTable("writes nothing, also after a restart",
		func(ctx context.Context, setup func(context.Context, *quarantineStage, string)) {
			name := uniqueName("no-work")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)
			setup(ctx, s, name)
			s.settle(ctx, name)
			before := objectVersions(ctx, name)

			s.mustPass(ctx, name)
			s.mustPass(ctx, name)
			startStage(ctx).mustPass(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/open fault that no rule matches
		Entry("an open failure that no rule matches", func(ctx context.Context, _ *quarantineStage, name string) {
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", false))
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/quarantined node
		Entry("a quarantined node", func(ctx context.Context, _ *quarantineStage, name string) {
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/released node
		Entry("a released node", func(ctx context.Context, s *quarantineStage, name string) {
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/no open fault
		Entry("a failure that opened and was resolved while the stage was stopped",
			func(ctx context.Context, _ *quarantineStage, name string) {
				createIncident(ctx, name, resolvedFailure(checkFailure("GpuXidError", "gpu-0", true)))
			}),
	)
})

var _ = Describe("A stage whose informers lag", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/recovery after a fault uncordons the node
	It("lifts the quarantine that it applied while its informers do not have it", func(ctx context.Context) {
		name := uniqueName("lagging-release")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx), nil)
		failure := checkFailure("GpuDcgmConnectivityFailure", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.mustPass(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		_, _ = s.pass(ctx, name)
		startStage(ctx).settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		expectReleased(ctx, name)
	})

	It("fails a release that finds no part to lift on a Node that its informers have from before the quarantine, "+
		"and writes nothing", func(ctx context.Context) {
		name := uniqueName("lagging-conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx), nil)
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
	})

	It("fails the pass whose Node update conflicts, and quarantines the node in the next "+
		"pass", func(ctx context.Context) {
		name := uniqueName("conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx), nil)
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

	Context("after a release that its informers do not have", func() {
		var (
			name    string
			failure v1alpha1.IncidentEntry
			s       *quarantineStage
		)

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("lagging")
			earlier := newStage(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
			createNode(ctx, name)
			failure = checkFailure("GpuDcgmConnectivityFailure", "gpu-0", true)
			createIncident(ctx, name, failure)
			earlier.settle(ctx, name)

			s = startStageWith(ctx, frozenInformers(ctx), nil)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.mustPass(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a fault after recovery quarantines the node again
		It("quarantines the node again for a later failure once its informers have the "+
			"release", func(ctx context.Context) {
			setFailures(ctx, name, resolvedFailure(failure), checkFailure("GpuNvlinkWatch", "gpu-2", true))
			s.settle(ctx, name)
			startStage(ctx).settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Plan).To(HaveField("Cordon", Not(BeNil())))
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a repeated recovery leaves the node in service
		It("fails the later passes with a conflict while they lift the cordon of the stale Node again, writes "+
			"nothing, and leaves the node in service", func(ctx context.Context) {
			before := objectVersions(ctx, name)

			for range 2 {
				_, err := s.pass(ctx, name)
				Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
			}

			Expect(objectVersions(ctx, name)).To(Equal(before))

			startStage(ctx).settle(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})
	})
})
