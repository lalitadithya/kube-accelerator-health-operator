package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The deletion of the Incident", func() {
	It("removes the conditions of the controller from the Node, also of an open failure, then its state label, and "+
		"then its finalizer", func(ctx SpecContext) {
		name := uniqueName("undo")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		incident := getIncident(ctx, name)
		incident.Finalizers = append(incident.Finalizers, holdFinalizer)
		Expect(env.Client.Update(ctx, incident)).To(Succeed())
		recordStage(ctx, name, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded, 1)
		r := newReconciler(cached, newClock())
		settle(ctx, r, name)
		Expect(typesOf(ctx, name)).To(HaveLen(2))
		Expect(stateOf(ctx, name)).To(Equal(v1alpha1.NodeStateQuarantined))

		deleteIncident(ctx, name)
		removal(ctx, r, name)

		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
		Expect(owns(getNode(ctx, name), conditionsManager, statusSubresource)).To(BeFalse(),
			"the field manager of the conditions owns no field of the Node")
		Expect(stateOf(ctx, name)).To(Equal(v1alpha1.NodeStateQuarantined), "the state label goes in the next pass")

		removal(ctx, r, name)

		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(v1alpha1.NodeStateLabel))
		Expect(owns(getNode(ctx, name), stateManager, "")).To(BeFalse(),
			"the field manager of the state label owns no field of the Node")
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer),
			"the finalizer goes in the next pass")

		pass(ctx, r, name)

		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf(holdFinalizer), "the finalizer of another owner stays")
	})

	It("removes the finalizer at once when the garbage collector deletes the Incident of a gone Node, and sends no "+
		"request to the Node", func(ctx SpecContext) {
		name := uniqueName("node-gone")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		recordStage(ctx, name, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded, 1)
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		settle(ctx, r, name)
		Expect(stateOf(ctx, name)).To(Equal(v1alpha1.NodeStateQuarantined))

		deleteNode(ctx, name)
		deleteIncident(ctx, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(counted.nodes.Load()+counted.states.Load()).To(BeEquivalentTo(2),
			"the conditions and the label before the delete, and no write after it")
	})

	It("keeps the finalizer while the cache lags the first write to the Node", func(ctx SpecContext) {
		name := uniqueName("lagging")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())
		pass(ctx, r, name)
		lagging := frozenCache(ctx, name)
		pass(ctx, r, name)
		deleteIncident(ctx, name)
		synced(ctx, informers, name)

		_, err := newReconciler(clientOf(splitReader{incidents: informers, nodes: lagging}), newClock()).Reconcile(ctx,
			requestOf(name))
		Expect(err).NotTo(HaveOccurred())
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
		Expect(typesOf(ctx, name)).To(ContainElement(corev1.NodeConditionType("NodeFailed")))

		removal(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
	})

	It("removes its finalizer when another field manager also owns a condition of the Incident", func(ctx SpecContext) {
		name := uniqueName("co-owned")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())
		applied(ctx, r, name)

		condition := conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		Expect(env.Client.Status().Apply(ctx, corev1ac.Node(name).WithStatus(corev1ac.NodeStatus().WithConditions(
			corev1ac.NodeCondition().WithType(condition.Type).WithStatus(condition.Status).
				WithReason(condition.Reason).WithMessage(condition.Message))), client.FieldOwner("someone"))).
			To(Succeed())

		deleteIncident(ctx, name)
		removal(ctx, r, name)
		pass(ctx, r, name)

		Expect(gone(ctx, name)).To(BeTrue())
		Expect(owns(getNode(ctx, name), conditionsManager, statusSubresource)).To(BeFalse())
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Reason", ReasonFailureOpen),
			"the condition of the other writer stays")
	})
})
