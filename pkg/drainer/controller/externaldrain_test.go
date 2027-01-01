package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// externalPolicy returns a pod policy that gives the pods of the namespaces to a drain plugin, or of all with none.
func externalPolicy(namespaces ...string) incidentv1alpha1.PodPolicy {
	return incidentv1alpha1.PodPolicy{Namespaces: namespaces, Mode: incidentv1alpha1.DrainModeExternal}
}

var _ = Describe("A drain with the mode External", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreDrain_CustomDrain_ByNameOwnedOneAtATime
	// NVSentinel: node-drainer/pkg/customdrain/client_integration_test.go: TestCustomDrainClient_Integration/StatusConditions
	It("gives the pods of the mode External to a drain plugin in one DrainRequest that refers to the Incident, evicts "+
		"the other pods, and ends when the plugin completes the DrainRequest, with no move of a pod of the plugin",
		func(ctx SpecContext) {
			external := createNamespace(ctx)
			createPolicy(ctx, drainRule(
				externalPolicy(external),
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, external, "slurm-worker", node.Name)
			createPod(ctx, namespace, "app", node.Name)
			incident := createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Draining the node",
			))

			drainRequest := onlyDrainRequest(ctx, node.Name)
			Expect(drainRequest.Spec).To(Equal(incidentv1alpha1.DrainRequestSpec{
				IncidentRef: incidentRefOf(node.Name),
				NodeName:    node.Name,
				Pods:        map[string][]string{external: {"slurm-worker"}},
			}))
			Expect(metav1.GetControllerOf(drainRequest)).To(
				And(HaveField("UID", incident.UID), HaveField("BlockOwnerDeletion", HaveValue(BeFalse()))),
				"the Incident controls its DrainRequest",
			)

			By("a new generation with the same plan keeps the DrainRequest: an entry of a lower type")
			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, gpuEntry("GPU-0"))
			})
			catchUp(ctx, node.Name)
			endPod(ctx, namespace, "app")

			Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(drainRequest.UID))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(drainRequest),
			))

			By("the drain waits while DrainComplete is not True")
			setDrainComplete(ctx, drainRequest, metav1.ConditionFalse)

			Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(drainRequest),
			))

			setDrainComplete(ctx, drainRequest, metav1.ConditionTrue)

			Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(waitResult))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
			Expect(evicted(ctx, external, "slurm-worker")).To(BeFalse(), "the drain never moves a pod of a plugin")
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(drainRequest.UID), "the drain creates one DrainRequest")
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
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			mustReconcile(ctx, reconciler, node.Name)

			first := onlyDrainRequest(ctx, node.Name)
			Expect(first.Spec).To(And(
				HaveField("IncidentRef", Equal(incidentRefOf(node.Name))),
				HaveField("Pods", Equal(map[string][]string{namespace: {"gpu-0"}})),
			))

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
			catchUp(ctx, node.Name)

			mustReconcile(ctx, reconciler, node.Name)
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(
				Equal(first.UID),
				"the DrainRequest of the new plan waits while the DrainRequest of the older plan runs",
			)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(first),
			))

			setDrainComplete(ctx, first, metav1.ConditionTrue)
			mustReconcile(ctx, reconciler, node.Name)
			Expect(drainRequestsOf(ctx, node.Name)).To(BeEmpty(), "the drain deletes the complete request of the older plan")

			mustReconcile(ctx, reconciler, node.Name)

			second := onlyDrainRequest(ctx, node.Name)
			Expect(second.UID).NotTo(Equal(first.UID))
			Expect(second.Name).To(Equal(first.Name), "the node has one DrainRequest name for each plan")
			Expect(second.Spec.Pods).To(HaveKeyWithValue(namespace, ConsistOf("gpu-0", "gpu-1")))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(second),
			))

			setDrainComplete(ctx, second, metav1.ConditionTrue)
			mustReconcile(ctx, reconciler, node.Name)

			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-0, gpu GPU-1",
			))
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(second.UID), "the node has one DrainRequest")
			Expect(evicted(ctx, namespace, "gpu-0")).To(BeFalse())
			Expect(evicted(ctx, namespace, "gpu-1")).To(BeFalse())
		})

	It("waits for the DrainRequest of the node that its cache does not have yet, and creates no second DrainRequest "+
		"for a new plan",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(externalPolicy()))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			lagging := newLaggingDrainer(ctx, gpuKinds())
			reconciler := newDrainer(ctx, gpuKinds())

			mustReconcile(ctx, reconciler, node.Name)
			first := onlyDrainRequest(ctx, node.Name)

			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
			catchUp(ctx, node.Name)
			mustReconcile(ctx, lagging, node.Name)

			Expect(drainRequestsOf(ctx, node.Name)).To(ConsistOf(HaveField("UID", first.UID)), "one DrainRequest on the node")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(first),
			))
		})

	It("gives the pods of a new revision of the impacts with the same devices to the drain plugin in a new DrainRequest",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(externalPolicy()))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			mustReconcile(ctx, reconciler, node.Name)
			first := onlyDrainRequest(ctx, node.Name)
			setDrainComplete(ctx, first, metav1.ConditionTrue)
			mustReconcile(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-0",
			))

			By("the failure of the GPU ends, and the GPU fails again")
			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Revision = 2
			})
			catchUp(ctx, node.Name)

			mustReconcile(ctx, reconciler, node.Name)
			Expect(drainRequestsOf(ctx, node.Name)).To(BeEmpty(), "the drain deletes the complete request of the first failure")

			mustReconcile(ctx, reconciler, node.Name)

			second := onlyDrainRequest(ctx, node.Name)
			Expect(second.UID).NotTo(Equal(first.UID), "the complete DrainRequest of the first failure does not count")
			Expect(second.Spec.Pods).To(Equal(map[string][]string{namespace: {"gpu-0"}}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(second),
			))
		})

	It("waits for the DrainRequest of the older plan when a new plan has no pod of the mode External left, and ends "+
		"only after the drain plugin completes it",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(externalPolicy()))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createIncident(ctx, node.Name, gpuEntry("GPU-0"))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			mustReconcile(ctx, reconciler, node.Name)

			first := onlyDrainRequest(ctx, node.Name)

			By("the plugin removes its last pod, and has not set DrainComplete yet")
			endPod(ctx, namespace, "gpu-0")

			By("a failure of a second GPU changes the scope of the drain")
			updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
			catchUp(ctx, node.Name)

			mustReconcile(ctx, reconciler, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(first),
			), "the remediation must not start before the plugin ends its drain")
			Expect(onlyDrainRequest(ctx, node.Name).UID).To(Equal(first.UID), "an empty pod list creates no DrainRequest")

			setDrainComplete(ctx, first, metav1.ConditionTrue)
			mustReconcile(ctx, reconciler, node.Name)

			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the pods of gpu GPU-0, gpu GPU-1",
			))
			Expect(drainRequestsOf(ctx, node.Name)).To(HaveLen(1))
		})

	It("creates no DrainRequest while the node has no pod of the mode External, and creates one for such a pod that "+
		"comes after the end of the drain",
		func(ctx SpecContext) {
			external := createNamespace(ctx)
			createPolicy(ctx, drainRule(
				externalPolicy(external),
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			mustReconcile(ctx, reconciler, node.Name)
			endPod(ctx, namespace, "app")
			mustReconcile(ctx, reconciler, node.Name)

			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Drained the node",
			))
			Expect(drainRequestsOf(ctx, node.Name)).To(BeEmpty())

			createPod(ctx, external, "late", node.Name)

			Expect(mustReconcile(ctx, reconciler, node.Name)).To(Equal(waitResult))

			drainRequest := onlyDrainRequest(ctx, node.Name)
			Expect(drainRequest.Spec.Pods).To(Equal(map[string][]string{external: {"late"}}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				waitingFor(drainRequest),
			))
			Expect(evicted(ctx, external, "late")).To(BeFalse())
		})

	It("has a required incidentRef: the API server refuses a DrainRequest with no incidentRef", func(ctx SpecContext) {
		drainRequest := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": incidentv1alpha1.GroupVersion.String(),
			"kind":       "DrainRequest",
			"metadata":   map[string]any{"name": uniqueName("no-ref"), "namespace": requestNamespace},
			"spec":       map[string]any{"nodeName": "node-a"},
		}}

		err := env.Client.Create(ctx, drainRequest)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the error %v", err)
		Expect(err).To(MatchError(ContainSubstring("spec.incidentRef: Required value")))
	})
})
