package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var (
	// nicFaultTaint is the taint of the NIC entries of the specs.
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
	policy := incidentv1alpha1.QuarantinePolicy{
		Cordon: &incidentv1alpha1.Cordon{Enabled: true},
		Taint:  nodeFailedTaint.DeepCopy(),
	}

	return policyRule("node-failed", incidentMatch("incident.type == 'NodeFailed'"), policy)
}

var _ = Describe("An entry that joins a quarantine", func() {
	It("is an entry that no rule matched, which holds the quarantine, and moves the quarantine to its rule once a "+
		"rule matches it",
		func(ctx context.Context) {
			const poolLabel = "example.com/pool"

			name := uniqueName("unmatched-unresolved")
			poolPolicy := incidentv1alpha1.QuarantinePolicy{
				Cordon: &incidentv1alpha1.Cordon{Enabled: true},
				Taint:  nicFaultTaint.DeepCopy(),
			}
			poolRule := policyRule("pool-fault", incidentMatch(checkExpression("NicFault")), poolPolicy)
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
			recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)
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
					Cordon:    &incidentv1alpha1.Cordon{Enabled: true},
					Taints: []incidentv1alpha1.QuarantineTaint{{
						Key:    nodeFailedTaint.Key,
						Value:  nodeFailedTaint.Value,
						Effect: nodeFailedTaint.Effect,
					}},
				},
				Rule: fullRule().Name,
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
			recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)

			setEntries(ctx, name, device, resolvedEntry(reboot))
			testStage.settle(ctx, name)

			waiting := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(waiting)).To(Equal("Waiting for remediation"))
			Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan and its generation stay")

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(nodeFailedTaint))
			nodeUpdates := countUpdates(ctx, node)

			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			testStage.settle(ctx, name)

			Expect(nodeUpdates()).To(Equal(1))
			expectFullQuarantine(ctx, name)
			moved := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
			Expect(quarantinedMessage(moved)).To(Equal("Quarantined"))
			Expect(moved.Status.Quarantine.Plan).To(HaveField("Type", incidentv1alpha1.IncidentTypeDeviceFailed))
			Expect(meta.FindStatusCondition(moved.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", moved.Generation),
			)
		})
})

var _ = Describe("A stage whose informers lag", func() {
	// NVSentinel: fault-quarantine/pkg/reconciler/session_actions_test.go: TestHandleEvent_OwnWriteNotInCache_DecidesFromLiveNode/recovery after a fault uncordons the node
	// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NoChanges
	It("records the unquarantine with no Node patch when its informers have the Node from before the quarantine, and "+
		"lifts the cordon in a later reconcile once its informers have the Node",
		func(ctx context.Context) {
			name := uniqueName("lagging-unquarantine")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), cordonRule("all", matchAll())))
			createNode(ctx, name)
			testStage := startStageWith(ctx, frozenInformers(ctx))
			entry := checkEntry("GpuDcgmConnectivityFailure", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.mustReconcile(ctx, name)

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			cordoned := getNode(ctx, name)
			patches := testStage.nodePatches.Load()

			testStage.mustReconcile(ctx, name)
			Expect(testStage.nodePatches.Load()).To(Equal(patches), "no patch of only the resourceVersion")
			Expect(getNode(ctx, name)).To(And(
				HaveField("Spec.Unschedulable", BeTrue()),
				HaveField("ResourceVersion", cordoned.ResourceVersion),
			))
			expectUnquarantined(ctx, name)

			startStage(ctx).settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse(), "a later reconcile lifts the cordon")
		})

	// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/spec change includes original resource version
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FailedStartNodeUpdate_NeverRecordsOrCordons
	It("fails the reconcile whose Node update conflicts, "+
		"and quarantines the node in the next reconcile", func(ctx context.Context) {
		name := uniqueName("conflict")
		createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-errors", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		testStage := startStageWith(ctx, frozenInformers(ctx))
		updateNode(ctx, name, withLabels(map[string]string{"example.com/pool": "a"}))
		createIncident(ctx, name, checkEntry("GpuXidError", "gpu-0", true))

		_, err := testStage.reconcileOnce(ctx, name)
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "error: %v", err)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
		Expect(getIncident(ctx, name).Status.Quarantine).To(BeNil(), "a failed Node update records no plan")
		Expect(quarantined(ctx, name)).To(And(
			HaveField("Status", metav1.ConditionFalse),
			HaveField("Reason", incidentv1alpha1.ReasonInProgress),
			HaveField("Message", And(HavePrefix("Cannot apply the quarantine plan: "), ContainSubstring("modified"))),
		), "the condition shows the conflict")

		startStage(ctx).mustReconcile(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
		expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
	})
})
