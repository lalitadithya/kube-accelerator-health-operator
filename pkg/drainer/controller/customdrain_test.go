package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// externalPolicy returns a pod policy that gives the pods of the namespaces to a drain plugin, or of all with none.
func externalPolicy(namespaces ...string) v1alpha1.PodPolicy {
	return v1alpha1.PodPolicy{Namespaces: namespaces, Mode: v1alpha1.DrainModeExternal}
}

var _ = Describe("A drain with the mode External", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_CustomDrain_ByNameOwnedOneAtATime
	// NVSentinel: node-drainer/pkg/customdrain/client_integration_test.go: TestCustomDrainClient_Integration/StatusConditions
	It("gives the pods of the mode External to a drain plugin in one DrainRequest of the Incident, evicts the other "+
		"pods, and ends when the plugin completes the DrainRequest, with no move of a pod of the plugin",
		func(ctx SpecContext) {
			external := createNamespace(ctx)
			createPolicy(ctx, drainRule(externalPolicy(external), v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, external, "slurm-worker", node.Name)
			createPod(ctx, namespace, "app", node.Name)
			incident := createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node"))

			request := onlyDrainRequest(ctx, node.Name)
			Expect(request.Spec).To(Equal(v1alpha1.DrainRequestSpec{
				NodeName:          node.Name,
				CheckName:         "DeviceFellOffBus",
				RecommendedAction: "REBOOT",
				HealthEventID:     node.Name,
				EntitiesImpacted:  []v1alpha1.EntityImpacted{{Type: v1alpha1.EntityKindNode, Value: node.Name}},
				PodsToDrain:       map[string][]string{external: {"slurm-worker"}},
			}))
			Expect(metav1.GetControllerOf(request)).To(And(HaveField("UID", incident.UID),
				HaveField("BlockOwnerDeletion", HaveValue(BeFalse()))), "the Incident controls its DrainRequest")

			By("a new generation with the same plan keeps the DrainRequest")
			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, v1alpha1.Impact{Reason: "NodeNotReady",
					Agent: agent, RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}})
			})
			catchUp(ctx, node.Name)
			endPod(ctx, namespace, "app")

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(request.UID))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				waitingFor(request)))

			By("the drain waits while DrainComplete is not True")
			setDrainComplete(ctx, request, metav1.ConditionFalse)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				waitingFor(request)))

			setDrainComplete(ctx, request, metav1.ConditionTrue)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Drained the node"))
			Expect(evicted(ctx, external, "slurm-worker")).To(BeFalse(), "the drain never moves a pod of a plugin")
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(request.UID), "the drain creates one DrainRequest")
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_CustomDrain_ByNameOwnedOneAtATime
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_CustomRecordThatResumes_WaitsForTheRunningCustomDrain
	It("gives the pods of a new plan to the drain plugin only after the DrainRequest of the older plan completes",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(externalPolicy()))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			mustPass(ctx, r, node.Name)

			first := onlyDrainRequest(ctx, node.Name)
			Expect(first.Spec).To(And(
				HaveField("CheckName", gpuReason), HaveField("RecommendedAction", "COMPONENT_RESET"),
				HaveField("EntitiesImpacted", Equal([]v1alpha1.EntityImpacted{{Type: "gpu", Value: "GPU-0"}})),
				HaveField("PodsToDrain", Equal(map[string][]string{namespace: {"gpu-0"}}))))

			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
			catchUp(ctx, node.Name)

			mustPass(ctx, r, node.Name)
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(first.UID),
				"the DrainRequest of the new plan waits while the DrainRequest of the older plan runs")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				waitingFor(first)))

			setDrainComplete(ctx, first, metav1.ConditionTrue)
			mustPass(ctx, r, node.Name)

			requests := drainRequestsOf(ctx, node.Name)
			Expect(requests).To(HaveLen(2))

			second := &requests[0]
			if second.UID == first.UID {
				second = &requests[1]
			}

			Expect(second.Spec.EntitiesImpacted).To(Equal([]v1alpha1.EntityImpacted{
				{Type: "gpu", Value: "GPU-0"}, {Type: "gpu", Value: "GPU-1"}}))
			Expect(second.Spec.PodsToDrain).To(HaveKeyWithValue(namespace, ConsistOf("gpu-0", "gpu-1")))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				waitingFor(second)))

			setDrainComplete(ctx, second, metav1.ConditionTrue)
			mustPass(ctx, r, node.Name)

			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-0, gpu GPU-1"))
			Expect(drainRequestsOf(ctx, node.Name)).To(HaveLen(2), "the drain creates one DrainRequest for each plan")
			Expect(evicted(ctx, namespace, "gpu-0")).To(BeFalse())
			Expect(evicted(ctx, namespace, "gpu-1")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_CustomRecordOfAClearedFault_CreatesNothing
	It("creates no DrainRequest while the node has no pod of the mode External, and creates one for such a pod that "+
		"comes after the end of the drain", func(ctx SpecContext) {
		external := createNamespace(ctx)
		createPolicy(ctx, drainRule(externalPolicy(external), v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		mustPass(ctx, r, node.Name)
		endPod(ctx, namespace, "app")
		mustPass(ctx, r, node.Name)

		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"Drained the node"))
		Expect(drainRequestsOf(ctx, node.Name)).To(BeEmpty())

		createPod(ctx, external, "late", node.Name)

		Expect(mustPass(ctx, r, node.Name)).To(Equal(waitResult))

		request := onlyDrainRequest(ctx, node.Name)
		Expect(request.Spec.PodsToDrain).To(Equal(map[string][]string{external: {"late"}}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			waitingFor(request)))
		Expect(evicted(ctx, external, "late")).To(BeFalse())
	})
})
