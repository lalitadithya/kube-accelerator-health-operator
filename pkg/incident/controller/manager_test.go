package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The incident controller in a manager, with the rules of the chart", func() {
	It("applies, repairs and removes the conditions and the state label", func(ctx SpecContext) {
		name := uniqueName("manager")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		recordStage(ctx, name, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded, 1)

		startManager(ctx, configWithChartRules(ctx), &writes{})

		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))
		Eventually(func() v1alpha1.NodeState { return stateOf(ctx, name) }).Should(Equal(v1alpha1.NodeStateQuarantined))

		Expect(env.Client.Status().Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.StrategicMergePatchType,
				[]byte(`{"status":{"conditions":[{"type":"NodeFailed","$patch":"delete"}]}}`)),
			client.FieldOwner("someone"))).To(Succeed())
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))

		Expect(env.Client.Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"`+v1alpha1.NodeStateLabel+
				`":"`+string(v1alpha1.NodeStateRemediating)+`"}}}`)), client.FieldOwner("someone"))).To(Succeed())
		Eventually(func() v1alpha1.NodeState { return stateOf(ctx, name) }).Should(Equal(v1alpha1.NodeStateQuarantined))

		setFailures(ctx, name, resolved(nodeFailure(name)))
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionFalse))

		deleteIncident(ctx, name)
		Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(v1alpha1.NodeStateLabel))
	})

	It("deletes the Incident of a released node, and removes its conditions first", func(ctx SpecContext) {
		released, open := uniqueName("released"), uniqueName("open")
		for _, name := range []string{released, open} {
			createIncident(ctx, name, createNode(ctx, name).UID, nodeFailure(name))
		}

		startManager(ctx, configWithChartRules(ctx), &writes{})

		for _, name := range []string{released, open} {
			Eventually(func() *corev1.NodeCondition {
				return conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)
			}).ShouldNot(BeNil(), name)
		}

		setFailures(ctx, released, resolved(nodeFailure(released)))
		recordQuarantine(ctx, released, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		Eventually(func() bool { return gone(ctx, released) }).Should(BeTrue())
		Expect(typesOf(ctx, released)).To(ConsistOf(corev1.NodeReady))

		Expect(gone(ctx, open)).To(BeFalse())
	})

	It("resolves the open impacts with validation tests of the selected entry", func(ctx SpecContext) {
		name := uniqueName("resolve")
		node := createNode(ctx, name)
		validated := withTests(nodeImpact(kernelPanic))
		untested := nodeImpact(thermal)
		ended := resolvedImpact(withTests(nodeImpact(pcieDown)))
		device := withTests(gpuImpact("GPU-0", xidError))
		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, device),
			nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, validated, untested, ended))
		recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
		before := getIncident(ctx, name)
		want := before.Spec.DeepCopy()
		want.Incidents[1].Impact[0].Resolved = true
		var counted writes

		startManager(ctx, configWithChartRules(ctx), &counted)

		Eventually(func() v1alpha1.IncidentSpec { return getIncident(ctx, name).Spec }).Should(Equal(*want),
			"only the impact with validation tests of the selected entry changes, and only resolved")
		after := getIncident(ctx, name)
		Expect(after.Generation).To(Equal(before.Generation + 1))
		owned := ownedFields(after)
		Expect(owned).To(ContainElements(resolvedField(v1alpha1.IncidentTypeNodeFailed, validated),
			resolvedField(v1alpha1.IncidentTypeNodeFailed, ended)),
			"the apply sends each resolved impact with validation tests again, with the same value")
		Expect(owned).NotTo(ContainElement(BeElementOf(resolvedField(v1alpha1.IncidentTypeNodeFailed, untested),
			resolvedField(v1alpha1.IncidentTypeDeviceFailed, device))))
		Expect(owned).To(HaveEach(MatchRegexp(`\.(type|entity|reason|agent|resolved)$`)),
			"the resolve owns the keys and resolved only")
		Consistently(counted.resolves.Load).Should(BeEquivalentTo(1),
			"Remediated is not at the new generation, so no other pass resolves")
	})
})
