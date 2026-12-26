package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

var _ = Describe("The incident controller in a manager, with the rules of the chart", func() {
	It("applies, repairs and removes the conditions and the state label", func(ctx SpecContext) {
		name := uniqueName("manager")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openNodeEntry(name))
		recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)

		startManager(ctx, configWithChartRules(ctx, true), &writes{}, true)

		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))
		Eventually(func() incidentv1alpha1.NodeState { return stateOf(ctx, name) }).
			Should(Equal(incidentv1alpha1.NodeStateQuarantined))

		deleteCondition := client.RawPatch(
			types.StrategicMergePatchType,
			[]byte(`{"status":{"conditions":[{"type":"NodeFailed","$patch":"delete"}]}}`),
		)
		Expect(env.Client.Status().Patch(
			ctx,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
			deleteCondition,
			client.FieldOwner("someone"),
		)).To(Succeed())
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionTrue))

		otherState := `{"metadata":{"labels":{"` + incidentv1alpha1.NodeStateLabel + `":"` +
			string(incidentv1alpha1.NodeStateRemediating) + `"}}}`
		Expect(env.Client.Patch(
			ctx,
			&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
			client.RawPatch(types.MergePatchType, []byte(otherState)),
			client.FieldOwner("someone"),
		)).To(Succeed())
		Eventually(func() incidentv1alpha1.NodeState { return stateOf(ctx, name) }).
			Should(Equal(incidentv1alpha1.NodeStateQuarantined))

		setEntries(ctx, name, resolved(openNodeEntry(name)))
		Eventually(func() *corev1.NodeCondition {
			return conditionOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed)
		}).Should(HaveField("Status", corev1.ConditionFalse))

		deleteIncident(ctx, name)
		Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
		Expect(getNode(ctx, name).Labels).NotTo(HaveKey(incidentv1alpha1.NodeStateLabel))
	})

	It("deletes the Incident of a released node, and removes its conditions first", func(ctx SpecContext) {
		released := uniqueName("released")

		open := uniqueName("open")
		for _, name := range []string{released, open} {
			createIncident(ctx, name, createNode(ctx, name).UID, openNodeEntry(name))
		}

		startManager(ctx, configWithChartRules(ctx, true), &writes{}, true)

		for _, name := range []string{released, open} {
			Eventually(func() *corev1.NodeCondition {
				return conditionOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed)
			}).ShouldNot(BeNil(), name)
		}

		setEntries(ctx, released, resolved(openNodeEntry(released)))
		recordQuarantine(ctx, released, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)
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
		createIncident(
			ctx,
			name,
			node.UID,
			deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, device),
			nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name, validated, untested, ended),
		)
		recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
		before := getIncident(ctx, name)
		want := before.Spec.DeepCopy()
		want.Incidents[1].Impact[0].Resolved = true

		var counted writes

		startManager(ctx, configWithChartRules(ctx, true), &counted, true)

		Eventually(func() incidentv1alpha1.IncidentSpec { return getIncident(ctx, name).Spec }).Should(
			Equal(*want),
			"only the impact with validation tests of the selected entry changes, and only resolved",
		)

		after := getIncident(ctx, name)
		Expect(after.Generation).To(Equal(before.Generation + 1))
		owned := ownedFields(after)
		Expect(owned).To(
			ContainElements(
				resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, validated),
				resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, ended),
			),
			"the apply sends each resolved impact with validation tests again, with the same value",
		)
		Expect(owned).NotTo(ContainElement(BeElementOf(
			resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, untested),
			resolvedField(incidentv1alpha1.IncidentTypeDeviceFailed, device),
		)))
		Expect(owned).To(
			HaveEach(MatchRegexp(`\.(type|entity|reason|agent|resolved)$`)),
			"the resolve owns the keys and resolved only",
		)
		Consistently(counted.resolves.Load).Should(
			BeEquivalentTo(1),
			"Remediated is not at the new generation, so no other pass resolves",
		)
	})

	It("runs no pass for a status write of a stage that changes no condition and no request, such as a plan",
		func(ctx SpecContext) {
			name, _ := remediatingNode(ctx)

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			incident := getIncident(ctx, name)
			plan := &incidentv1alpha1.IncidentStatus{LogCollection: &incidentv1alpha1.LogCollectionStatus{
				Plan:               &incidentv1alpha1.LogCollectionPlan{Type: incidentv1alpha1.IncidentTypeDeviceFailed},
				ObservedGeneration: incident.Generation,
			}}
			owner := stageManagers[incidentv1alpha1.ConditionLogCollected]
			_, err = stage.Record(ctx, env.Client, incident, owner, plan, metav1.Condition{})
			Expect(err).NotTo(HaveOccurred())

			Consistently(func() (float64, error) { return testenv.Passes(Name) }).
				WithTimeout(2 * time.Second).
				Should(Equal(before))
		})

	DescribeTable("runs a pass for a change of each field of the Incident that a case of a pass reads",
		func(ctx SpecContext, change func(ctx context.Context, name string, impact incidentv1alpha1.Impact)) {
			name, impact := remediatingNode(ctx)

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

			change(ctx, name, impact)

			Eventually(func() (float64, error) { return testenv.Passes(Name) }).
				Should(BeNumerically(">", before))
		},
		Entry("a new generation", func(ctx context.Context, name string, _ incidentv1alpha1.Impact) {
			setPaused(ctx, name, true)
		}),
		Entry("the delete", func(ctx context.Context, name string, _ incidentv1alpha1.Impact) {
			deleteIncident(ctx, name)
		}),
		Entry("its finalizer", func(ctx context.Context, name string, _ incidentv1alpha1.Impact) {
			incident := getIncident(ctx, name)
			controllerutil.RemoveFinalizer(incident, incidentv1alpha1.NodeConditionsFinalizer)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())
		}),
		Entry("the condition of a stage", func(ctx context.Context, name string, _ incidentv1alpha1.Impact) {
			recordStage(ctx, name, incidentv1alpha1.ConditionDrained, incidentv1alpha1.ReasonInProgress, 1)
		}),
		Entry("the requests of a stage", func(ctx context.Context, name string, impact incidentv1alpha1.Impact) {
			recordRequests(
				ctx,
				name,
				incidentv1alpha1.ReasonInProgress,
				escalation(incidentv1alpha1.IncidentTypeDeviceFailed, impact),
			)
		}),
	)
})

var _ = Describe("The incident controller in a manager, with the chart defaults", func() {
	It("resolves the impacts with validation tests, and deletes the Incident of the released node, with no right on "+
		"the Nodes",
		func(ctx SpecContext) {
			name := uniqueName("defaults")
			node := createNode(ctx, name)
			createIncident(
				ctx,
				name,
				node.UID,
				nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name, withTests(nodeImpact(kernelPanic))),
			)
			recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)
			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)

			startManager(ctx, configWithChartRules(ctx, false), &writes{}, false)

			Eventually(func() bool { return incidentv1alpha1.IncidentResolved(&getIncident(ctx, name).Spec) }).
				Should(BeTrue())

			recordQuarantine(ctx, name, metav1.ConditionFalse, incidentv1alpha1.ReasonUnquarantined)
			Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue())
		})
})

// remediatingNode runs the controller on a node in remediation for a GPU failure, and returns the node and impact.
func remediatingNode(ctx context.Context) (string, incidentv1alpha1.Impact) {
	GinkgoHelper()

	name := uniqueName("inputs")
	node := createNode(ctx, name)
	impact := widerLadder("GPU-0", xidError)
	createIncident(
		ctx,
		name,
		node.UID,
		deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, impact),
		nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name),
	)
	recordStage(ctx, name, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded, 1)
	recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)

	startManager(ctx, configWithChartRules(ctx, true), &writes{}, true)

	Eventually(func() incidentv1alpha1.NodeState { return stateOf(ctx, name) }).
		Should(Equal(incidentv1alpha1.NodeStateRemediating))

	return name, impact
}
