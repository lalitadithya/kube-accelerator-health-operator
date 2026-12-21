package nodeconditions

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The writes of the controller", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_SkipsRepeats
	It("sends no request when the Node has the conditions of the Incident, also after a write of a stage",
		func(ctx SpecContext) {
			name := uniqueName("no-change")
			node := createNode(ctx, name)
			incident := createIncident(ctx, name, node.UID, nodeFailure(name))
			var counted writes
			r := newReconciler(countWrites(cached, &counted), newClock())
			applied(ctx, r, name)
			Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
			version := getNode(ctx, name).ResourceVersion

			_, err := stage.Record(ctx, env.Client, incident, "quarantine",
				&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
				v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
					v1alpha1.ReasonSucceeded, "set by the spec"))
			Expect(err).NotTo(HaveOccurred())
			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
			Expect(counted.incidents.Load()).To(BeEquivalentTo(1), "the finalizer only")
			Expect(getNode(ctx, name).ResourceVersion).To(Equal(version))
		})

	It("sends no request when another writer applied the conditions of the Incident first, and leaves them to it",
		func(ctx SpecContext) {
			name := uniqueName("written-first")
			node := createNode(ctx, name)
			failure := nodeFailure(name)
			status := corev1ac.NodeStatus()
			for _, condition := range wantedConditions([]v1alpha1.IncidentEntry{failure}, nil, metav1.NewTime(start)) {
				status.WithConditions(corev1ac.NodeCondition().WithType(condition.Type).WithStatus(condition.Status).
					WithReason(condition.Reason).WithMessage(condition.Message))
			}
			Expect(env.Client.Status().Apply(ctx, corev1ac.Node(name).WithStatus(status),
				client.FieldOwner("someone"))).To(Succeed())
			createIncident(ctx, name, node.UID, failure)
			var counted writes
			r := newReconciler(countWrites(cached, &counted), newClock())

			applied(ctx, r, name)
			Expect(counted.nodes.Load()).To(BeZero())
			Expect(ownsConditions(getNode(ctx, name))).To(BeFalse())

			deleteIncident(ctx, name)
			pass(ctx, r, name)

			Expect(gone(ctx, name)).To(BeTrue())
			Expect(counted.nodes.Load()).To(BeZero())
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Reason", ReasonFailureOpen))
		})

	It("writes no change of a time alone", func(ctx SpecContext) {
		name := uniqueName("time-only")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		clk := newClock()
		var counted writes
		r := newReconciler(countWrites(cached, &counted), clk)
		applied(ctx, r, name)

		clk.SetTime(start.Add(24 * time.Hour))
		pass(ctx, r, name)

		Expect(counted.nodes.Load()).To(BeEquivalentTo(1))
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(
			HaveField("LastHeartbeatTime", at(start)))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_NewFaultJoiningIsAChange
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_AddMessages
	It("writes once for a new entity of an open failure, and not again for the same Incident", func(ctx SpecContext) {
		name := uniqueName("new-entity")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
			gpuImpact("gpu-0", doubleBitECC)))
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		applied(ctx, r, name)

		setFailures(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", doubleBitECC),
			gpuImpact("gpu-1", doubleBitECC)))
		pass(ctx, r, name)
		pass(ctx, r, name)

		Expect(counted.nodes.Load()).To(BeEquivalentTo(2))
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Message",
			"gpu gpu-0: GpuDoubleBitEccError (recovery: COMPONENT_RESET); "+
				"gpu gpu-1: GpuDoubleBitEccError (recovery: COMPONENT_RESET)"))
	})

	DescribeTable("applies a condition again that someone else removes or changes",
		func(ctx SpecContext, patch string) {
			name := uniqueName("repair")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			r := newReconciler(cached, newClock())
			applied(ctx, r, name)
			want := conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)

			Expect(env.Client.Status().Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
				client.RawPatch(types.StrategicMergePatchType, []byte(patch)), client.FieldOwner("someone"))).
				To(Succeed())
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).NotTo(Equal(want))

			pass(ctx, r, name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(Equal(want))
		},
		Entry("a removal", `{"status":{"conditions":[{"type":"NodeFailed","$patch":"delete"}]}}`),
		Entry("a change of the status", `{"status":{"conditions":[{"type":"NodeFailed","status":"False"}]}}`),
		Entry("a change of the message", `{"status":{"conditions":[{"type":"NodeFailed","message":"edited"}]}}`),
	)

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_condition_race_envtest_test.go: TestK8sConnector_WithEnvtest_ConditionWriteKeepsConcurrentConditionChange
	It("keeps the conditions of the kubelet and of the other writers, also at the removal of its own", func(ctx SpecContext) {
		name := uniqueName("others")
		node := createNode(ctx, name)
		node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{
			Type: "KernelDeadlock", Status: corev1.ConditionFalse, Reason: "KernelHasNoDeadlock",
			LastHeartbeatTime: metav1.NewTime(start), LastTransitionTime: metav1.NewTime(start),
		})
		Expect(env.Client.Status().Update(ctx, node, client.FieldOwner("node-problem-detector"))).To(Succeed())
		others := getNode(ctx, name).Status.Conditions
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())

		applied(ctx, r, name)
		Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady, corev1.NodeConditionType("KernelDeadlock"),
			corev1.NodeConditionType("NodeFailed")))

		deleteIncident(ctx, name)
		removal(ctx, r, name)

		Expect(getNode(ctx, name).Status.Conditions).To(Equal(others))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_condition_race_envtest_test.go: TestK8sConnector_WithEnvtest_ConditionWriteIgnoresNodeMetadataWrites
	It("does not conflict with the cordon, the taints and the labels of another writer", func(ctx SpecContext) {
		name := uniqueName("metadata")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		var quarantined bool
		c := interceptor.NewClient(cached, interceptor.Funcs{SubResourceApply: func(ctx context.Context,
			c client.Client, subResource string, obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption) error {
			Expect(env.Client.Patch(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}},
				client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"quarantined":"true"}},`+
					`"spec":{"unschedulable":true,"taints":[{"key":"quarantined","effect":"NoSchedule"}]}}`)),
				client.FieldOwner("quarantine"))).To(Succeed())
			quarantined = true

			return c.SubResource(subResource).Apply(ctx, obj, opts...)
		}})

		applied(ctx, newReconciler(c, newClock()), name)

		Expect(quarantined).To(BeTrue(), "the pass reached the apply")
		Expect(getNode(ctx, name)).To(And(
			HaveField("Spec.Unschedulable", BeTrue()),
			HaveField("Status.Conditions", ContainElement(HaveField("Type", corev1.NodeConditionType("NodeFailed"))))))
	})
})
