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

// The specs of the failures that join a quarantine, of the passes with no work, and of a stage whose informers lag
// behind its writes.

var (
	gpuFaultTaint = corev1.Taint{Key: "nvidia.com/gpu-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
	nicFaultTaint = corev1.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}
)

// gpuFaultRule taints the node of a GpuFault failure, and does not cordon it.
func gpuFaultRule() v1alpha1.PipelineRule {
	return sectionRule("gpu-fault", checkMatch("GpuFault"), v1alpha1.QuarantineSection{Taint: gpuFaultTaint.DeepCopy()})
}

// nicFaultRule taints the node of a NicFault failure, and cordons it when cordon is true. Its priority is higher than
// the priority of gpuFaultRule, so it decides when its failure joins a quarantine of a GpuFault failure.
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
	// fault-quarantine applies the actions of both faults. Here the rule with the highest priority decides the
	// quarantine of both failures.
	It("starts the quarantine of two failures of one write of the incident service in one Node update, with the rule "+
		"that decides",
		func(ctx context.Context) {
			name, policy := uniqueName("two-in-one"), uniqueName("gpu")
			s := newStage(ctx, pipelinePolicy(policy, gpuFaultRule(), nicFaultRule(true)))
			count := countUpdates(ctx, createNode(ctx, name))
			createIncident(ctx, name, checkFailure("GpuFault", "gpu-0", true), checkFailure("NicFault", "gpu-1", true))

			s.settle(ctx, name)

			Expect(count()).To(Equal(1))
			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(incident)).To(Equal("Quarantined by the rule " + policy + "/nic-fault"))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_SecondFault_JoinsInOneNodeUpdate
	It("joins in one Node update, and the cordon that it adds counts in the circuit breakers", func(ctx context.Context) {
		name, other := uniqueName("join"), uniqueName("join-other")
		earlier := pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true))
		s := newStage(ctx, earlier)
		node := createNode(ctx, name)
		gpuFault := checkFailure("GpuFault", "gpu-0", true)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		// A restart with a breaker, which has no quarantine in its window, and a limit of one node.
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
		Expect(taintsOf(joined)).To(ConsistOf(gpuFaultTaint, nicFaultTaint))

		createIncident(ctx, other, checkFailure("GpuFault", "gpu-0", true))
		restarted.settle(ctx, other)
		expectNotQuarantined(ctx, other)
		Expect(breakerState(ctx, policy)).To(Equal(string(breaker.StateTripped)))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_AppliesItsTaintAndCordon
	It("adds its taint and its cordon, and the release lifts every action of the quarantine", func(ctx context.Context) {
		name := uniqueName("later-cordon")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true)))
		createNode(ctx, name)
		gpuFault, nicFault := checkFailure("GpuFault", "gpu-0", true), checkFailure("NicFault", "gpu-1", true)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		setFailures(ctx, name, gpuFault, nicFault)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(gpuFaultTaint, nicFaultTaint))
		incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
		Expect(incident.Status.Quarantine.CordonPreExisting).To(BeFalse())
		Expect(incident.Status.Quarantine.Taints).To(HaveLen(2))

		setFailures(ctx, name, resolvedFailure(gpuFault), resolvedFailure(nicFault))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_WithoutCordonRule_DoesNotCordon
	It("adds its taint and no cordon when its rule does not cordon", func(ctx context.Context) {
		name := uniqueName("later-no-cordon")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(false)))
		createNode(ctx, name)
		gpuFault := checkFailure("GpuFault", "gpu-0", true)
		createIncident(ctx, name, gpuFault)
		s.settle(ctx, name)

		setFailures(ctx, name, gpuFault, checkFailure("NicFault", "gpu-1", true))
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(taintsOf(node)).To(ConsistOf(gpuFaultTaint, nicFaultTaint))
		Expect(getIncident(ctx, name).Status.Quarantine.Cordoned).To(BeFalse())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestE2E_LaterEventOnQuarantinedNode_PreExistingTaintAndCordon_SurviveRecovery
	It("records the taint and the cordon that the node already had as pre-existing, and the release keeps them",
		func(ctx context.Context) {
			name := uniqueName("later-pre-existing")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), gpuFaultRule(), nicFaultRule(true)))
			createNode(ctx, name, cordoned, withTaints(nicFaultTaint))
			gpuFault, nicFault := checkFailure("GpuFault", "gpu-0", true), checkFailure("NicFault", "gpu-1", true)
			createIncident(ctx, name, gpuFault)
			s.settle(ctx, name)

			setFailures(ctx, name, gpuFault, nicFault)
			s.settle(ctx, name)

			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.CordonPreExisting).To(BeTrue())
			Expect(incident.Status.Quarantine.Taints).To(ConsistOf(
				v1alpha1.AppliedTaint{Key: gpuFaultTaint.Key, Value: "true", Effect: corev1.TaintEffectNoSchedule},
				v1alpha1.AppliedTaint{Key: nicFaultTaint.Key, Value: "true", Effect: corev1.TaintEffectNoSchedule,
					PreExisting: true}))

			setFailures(ctx, name, resolvedFailure(gpuFault), resolvedFailure(nicFault))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nicFaultTaint))
			expectReleased(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_OpenFaultAtARelease_QuarantinesWhenALabelMatchesIt
	It("is a failure that no rule matched, which holds the quarantine, and joins it once a rule matches it",
		func(ctx context.Context) {
			// The quarantine stage releases only the node of a resolved Incident. Thus the open failure holds the
			// quarantine, and joins it when a rule matches it.
			const poolLabel = "example.com/pool"

			name := uniqueName("unmatched-open")
			poolRule := sectionRule("pool-fault", incidentMatch(checkExpression("NicFault")),
				v1alpha1.QuarantineSection{Taint: nicFaultTaint.DeepCopy()})
			poolRule.Match.All = append(poolRule.Match.All,
				v1alpha1.Rule{Kind: v1alpha1.RuleKindNode, Expression: "'" + poolLabel + "' in node.metadata.labels"})
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError")),
				poolRule))
			createNode(ctx, name)
			xid, nic := checkFailure("GpuXidError", "gpu-0", true), checkFailure("NicFault", "gpu-1", true)
			createIncident(ctx, name, xid, nic)
			s.settle(ctx, name)
			Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))

			setFailures(ctx, name, resolvedFailure(xid), nic)
			s.settle(ctx, name)
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

			updateNode(ctx, name, withLabels(map[string]string{poolLabel: "a"}))
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint, nicFaultTaint))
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
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_NodeMissingFromCache_ReadsLiveAndQuarantines
	It("reads a Node that its informers do not have from the API server, and quarantines it", func(ctx context.Context) {
		name := uniqueName("missing-from-cache")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		s := startStageWith(ctx, frozenInformers(ctx), informers)
		createNode(ctx, name)
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))

		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/recovery after a fault uncordons the node
	It("lifts the quarantine that it applied while its informers do not have it", func(ctx context.Context) {
		name := uniqueName("lagging-release")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx), informers)
		failure := checkFailure("GpuDcgmConnectivityFailure", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		expectReleased(ctx, name)
	})

	It("fails the pass whose Node update conflicts, and quarantines the node in the next pass", func(ctx context.Context) {
		// The format: a pass sends each request once. The rate limiter of the controller runs the pass again.
		name := uniqueName("conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		s := startStageWith(ctx, frozenInformers(ctx), informers)
		updateNode(ctx, name, withLabels(map[string]string{"example.com/pool": "a"}))
		createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.mustPass(ctx, name) // the finalizer comes first

		_, err := s.pass(ctx, name)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		s.mustPass(ctx, name)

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

			s = startStageWith(ctx, frozenInformers(ctx), informers)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a fault after recovery quarantines the node again
		It("quarantines the node again for a later failure, with a cordon of its own", func(ctx context.Context) {
			setFailures(ctx, name, resolvedFailure(failure), checkFailure("GpuNvlinkWatch", "gpu-2", true))
			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine.Cordoned).To(BeTrue())
			Expect(incident.Status.Quarantine.CordonPreExisting).To(BeFalse())
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/a repeated recovery leaves the node in service
		It("leaves the node in service at the later passes", func(ctx context.Context) {
			before := objectVersions(ctx, name)

			s.mustPass(ctx, name)
			s.mustPass(ctx, name)

			Expect(objectVersions(ctx, name)).To(Equal(before))
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})
	})
})
