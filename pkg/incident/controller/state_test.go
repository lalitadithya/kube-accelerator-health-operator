package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The state label of the Node", func() {
	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Observed NVSentinel expected state label changes
	It("follows the latest stage of the pipeline at the generation of Quarantined", func(ctx SpecContext) {
		name := uniqueName("stages")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openNodeEntry(name))

		reconciler := newReconciler(cached, newClock())
		settle(ctx, reconciler, name)
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(incidentv1alpha1.NodeStateLabel), "the node is not quarantined")

		recordAndExpectState := func(conditionType, reason string, want incidentv1alpha1.NodeState) {
			GinkgoHelper()

			recordStage(ctx, name, conditionType, reason, 1)
			settle(ctx, reconciler, name)
			Expect(stateOf(ctx, name)).To(Equal(want), "%s %s", conditionType, reason)
		}

		recordAndExpectState(
			incidentv1alpha1.ConditionQuarantined,
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.NodeStateQuarantined,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionDrained,
			incidentv1alpha1.ReasonInProgress,
			incidentv1alpha1.NodeStateDraining,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionDrained,
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.NodeStateDrainSucceeded,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionLogCollected,
			incidentv1alpha1.ReasonInProgress,
			incidentv1alpha1.NodeStateLogCollecting,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionLogCollected,
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.NodeStateLogCollectionSucceeded,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionRemediated,
			incidentv1alpha1.ReasonInProgress,
			incidentv1alpha1.NodeStateRemediating,
		)
		recordAndExpectState(
			incidentv1alpha1.ConditionRemediated,
			incidentv1alpha1.ReasonSucceeded,
			incidentv1alpha1.NodeStateRemediationSucceeded,
		)
	})

	// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Remediation failed label is set
	It("keeps the state of the remediation while the quarantine holds the node at an older generation for it",
		func(ctx SpecContext) {
			name := uniqueName("hold")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openNodeEntry(name))
			recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)
			recordStage(ctx, name, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonSucceeded, 1)
			recordStage(ctx, name, incidentv1alpha1.ConditionLogCollected, incidentv1alpha1.ReasonSucceeded, 1)
			recordStage(ctx, name, incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonInProgress, 1)

			reconciler := newReconciler(cached, newClock())
			settle(ctx, reconciler, name)
			Expect(stateOf(ctx, name)).To(Equal(incidentv1alpha1.NodeStateRemediating))

			setEntries(ctx, name, resolved(openNodeEntry(name)))
			settle(ctx, reconciler, name)

			Expect(getIncident(ctx, name).Generation).To(BeEquivalentTo(2))
			Expect(conditionOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed)).To(
				HaveField("Status", corev1.ConditionFalse),
			)
			Expect(stateOf(ctx, name)).To(
				Equal(incidentv1alpha1.NodeStateRemediating),
				"no stage has the generation of the resolved entry yet",
			)

			recordStage(ctx, name, incidentv1alpha1.ConditionRemediated, incidentv1alpha1.ReasonFailed, 1)
			settle(ctx, reconciler, name)

			Expect(stateOf(ctx, name)).To(Equal(incidentv1alpha1.NodeStateRemediationFailed))
		})

	// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Observed NVSentinel expected state label changes
	It("removes the label at the release, and shows the stages again from quarantined for a later quarantine",
		func(ctx SpecContext) {
			name := uniqueName("release")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, openNodeEntry(name))
			recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)
			recordStage(ctx, name, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonFailed, 1)

			reconciler := newReconciler(cached, newClock())
			settle(ctx, reconciler, name)
			Expect(stateOf(ctx, name)).To(Equal(incidentv1alpha1.NodeStateDrainFailed))

			setEntries(ctx, name, resolved(openNodeEntry(name)))
			recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined, 2)
			laterImpact := nodeEntry(
				incidentv1alpha1.IncidentTypeNodeFailed,
				name,
				resolvedImpact(nodeImpact(fellOffBus)),
				nodeImpact(kernelPanic),
			)
			setEntries(ctx, name, laterImpact)
			settle(ctx, reconciler, name)

			Expect(gone(ctx, name)).To(BeFalse(), "a later failure keeps the Incident")
			Expect(getNode(ctx, name).Labels).NotTo(HaveKey(incidentv1alpha1.NodeStateLabel))

			recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 3)
			settle(ctx, reconciler, name)
			Expect(stateOf(ctx, name)).To(
				Equal(incidentv1alpha1.NodeStateQuarantined),
				"the failed drain of the earlier generation does not count",
			)

			recordStage(ctx, name, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonStopped, 3)
			settle(ctx, reconciler, name)
			Expect(stateOf(ctx, name)).To(Equal(incidentv1alpha1.NodeStateQuarantined), "a stopped drain has no state")
		})

	It("does not create the Node again when the Node is gone and the cache still has it", func(ctx SpecContext) {
		name := uniqueName("gone-node")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openNodeEntry(name))
		settle(ctx, newReconciler(cached, newClock()), name)
		lagging := frozenCache(ctx, name)
		recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)
		deleteNode(ctx, name)
		synced(ctx, informers, name)

		var counted writes

		laggingClient := countWrites(clientOf(splitReader{incidents: informers, nodes: lagging}), &counted)
		_, err := newReconciler(laggingClient, newClock()).Reconcile(ctx, requestOf(name))

		Expect(err).NotTo(HaveOccurred())
		Expect(counted.states.Load()).To(BeEquivalentTo(1), "the pass reached the apply of the label")
		Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: name}, &corev1.Node{}))).To(
			BeTrue(),
			"the apply has the UID of the Node, so it does not create a Node",
		)
	})
})
