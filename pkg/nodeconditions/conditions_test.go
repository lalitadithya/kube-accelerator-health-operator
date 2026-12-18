package nodeconditions

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The conditions of the open failures", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeConditionUpdate
	// NVSentinel names the condition after the check and the reason after its health, such as GpuXidErrorIsNotHealthy.
	// The controller names it after the type of the failure.
	It("applies an open failure of the node to the condition NodeFailed, after the finalizer", func(ctx SpecContext) {
		name := uniqueName("open")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		r := newReconciler(cached, newClock())

		pass(ctx, r, name)
		Expect(getIncident(ctx, name).Finalizers).To(ConsistOf(v1alpha1.NodeConditionsFinalizer))
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(BeNil(),
			"the finalizer comes in a pass of its own, before the first write to the Node")

		pass(ctx, r, name)
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
			HaveField("Status", corev1.ConditionTrue),
			HaveField("Reason", ReasonFailureOpen),
			HaveField("Message", "Node "+name+": DeviceFellOffBus (recovery: REBOOT)"),
			HaveField("LastHeartbeatTime", at(start)),
			HaveField("LastTransitionTime", at(start))))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_MultipleCheckTypes
	// NVSentinel applies only the fatal events to conditions, and writes a node Event for each other event. The
	// incident service merges the degraded reports into entries that resolve as the failed ones, so each type gets its
	// own condition.
	It("applies each type of failure to its own condition: failed and degraded, of the node and of a device",
		func(ctx SpecContext) {
			name := uniqueName("types")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID,
				nodeFailure(name),
				openEntry(v1alpha1.IncidentTypeNodeDegraded, nodeImpact(name, thermal)),
				openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", doubleBitECC)),
				resolvedEntry(v1alpha1.IncidentTypeDeviceDegraded))

			applied(ctx, newReconciler(cached, newClock()), name)

			Expect(getNode(ctx, name).Status.Conditions).To(ConsistOf(
				HaveField("Type", corev1.NodeReady),
				And(HaveField("Type", corev1.NodeConditionType("NodeFailed")),
					HaveField("Status", corev1.ConditionTrue)),
				And(HaveField("Type", corev1.NodeConditionType("NodeDegraded")),
					HaveField("Status", corev1.ConditionTrue),
					HaveField("Message", "Node "+name+": ThermalLimitReached (recovery: REBOOT)")),
				And(HaveField("Type", corev1.NodeConditionType("DeviceFailed")),
					HaveField("Status", corev1.ConditionTrue),
					HaveField("Message", "GPU gpu-0: GpuDoubleBitEccError (recovery: COMPONENT_RESET)")),
				And(HaveField("Type", corev1.NodeConditionType("DeviceDegraded")),
					HaveField("Status", corev1.ConditionFalse),
					HaveField("Reason", ReasonFailureResolved),
					HaveField("Message", "Resolved")),
			))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_MultipleEntities
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_SharedEntityIsNotTheSameFault
	// A device failure whose recovery is a reboot is a failure of the node, so NodeFailed can name a GPU.
	It("names each impacted entity with its reasons, in the order of the Incident", func(ctx SpecContext) {
		name := uniqueName("entities")
		node := createNode(ctx, name)
		gpu := gpuImpact("gpu-1", "XID79")
		gpu.RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: reboot}}
		createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeNodeFailed,
			nodeImpact(name, fellOffBus, "XID48"), gpu, v1alpha1.Impact{Selector: v1alpha1.EntitySelector{Kind: "NIC"}}))

		applied(ctx, newReconciler(cached, newClock()), name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Message",
			"Node "+name+": DeviceFellOffBus, XID48 (recovery: REBOOT); GPU gpu-1: XID79 (recovery: REBOOT); NIC"))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_SpecialCharactersInMessage
	// NVSentinel replaces each ";" of an event message, because it splits the condition message at ";" to read it
	// back. The controller never reads a message back, so the reasons stay as they are.
	It("keeps the special characters of the reasons as they are", func(ctx SpecContext) {
		name := uniqueName("characters")
		node := createNode(ctx, name)
		reason := "Error: GPU failed with status <critical> @10:30AM; link 3 is down, GPU ünïcödé"
		createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", reason)))

		applied(ctx, newReconciler(cached, newClock()), name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Message",
			"GPU gpu-0: "+reason+" (recovery: COMPONENT_RESET)"))
	})

	It("applies a failure in an unknown state to a condition Unknown", func(ctx SpecContext) {
		name := uniqueName("unknown")
		node := createNode(ctx, name)
		entry := nodeFailure(name)
		entry.Status = metav1.ConditionUnknown
		createIncident(ctx, name, node.UID, entry)

		applied(ctx, newReconciler(cached, newClock()), name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
			HaveField("Status", corev1.ConditionUnknown), HaveField("Reason", ReasonFailureUnknown)))
	})

	// The incident service writes one entry for each type. Someone else can write more, and a second entry must not
	// hide an open failure.
	It("merges the entries of one type into one condition, which is True while one of them is open",
		func(ctx SpecContext) {
			name := uniqueName("merged")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, resolvedEntry(v1alpha1.IncidentTypeDeviceFailed),
				openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-2", doubleBitECC)))

			applied(ctx, newReconciler(cached, newClock()), name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(And(
				HaveField("Status", corev1.ConditionTrue),
				HaveField("Message", "GPU gpu-2: GpuDoubleBitEccError (recovery: COMPONENT_RESET)")))
		})
})

var _ = Describe("The end of a failure", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeConditionClear
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestUpdateNodeCondition_StatusChange
	// NVSentinel leaves the condition False with the message "No Health Failures". The controller keeps the message of
	// the resolved entry, and removes the condition only with the Incident.
	It("sets the condition False with the reason FailureResolved, and sets its transition time", func(ctx SpecContext) {
		name := uniqueName("resolved")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)

		clk.SetTime(start.Add(time.Hour))
		setFailures(ctx, name, resolvedEntry(v1alpha1.IncidentTypeNodeFailed))
		pass(ctx, r, name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
			HaveField("Status", corev1.ConditionFalse),
			HaveField("Reason", ReasonFailureResolved),
			HaveField("Message", "Resolved"),
			HaveField("LastHeartbeatTime", at(start.Add(time.Hour))),
			HaveField("LastTransitionTime", at(start.Add(time.Hour)))))
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.NodeConditionsFinalizer))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_TransitionTimeUpdates
	// As in NVSentinel since #1845, the heartbeat time moves only with a change of the condition.
	It("keeps the transition time while the status stays, and moves the heartbeat time only with a change",
		func(ctx SpecContext) {
			name := uniqueName("times")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			clk := newClock()
			r := newReconciler(cached, clk)
			applied(ctx, r, name)

			clk.SetTime(start.Add(time.Minute))
			setFailures(ctx, name, openEntry(v1alpha1.IncidentTypeNodeFailed, nodeImpact(name, fellOffBus, "XID48")))
			pass(ctx, r, name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
				HaveField("LastTransitionTime", at(start)),
				HaveField("LastHeartbeatTime", at(start.Add(time.Minute)))))

			clk.SetTime(start.Add(2 * time.Minute))
			setFailures(ctx, name, openEntry(v1alpha1.IncidentTypeNodeFailed, nodeImpact(name, fellOffBus, "XID48")),
				openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", doubleBitECC)))
			pass(ctx, r, name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
				HaveField("LastTransitionTime", at(start)),
				HaveField("LastHeartbeatTime", at(start.Add(time.Minute)))),
				"a change of another condition does not move the times of this condition")
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(
				HaveField("LastTransitionTime", at(start.Add(2*time.Minute))))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_PartialRecoveryKeepsOtherFaults
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_RemoveMessages
	// The incident service removes the impact of a GPU that recovers. NVSentinel removes the message of the GPU from
	// the condition.
	It("keeps the condition open while another entity of the type fails", func(ctx SpecContext) {
		name := uniqueName("partial")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, openEntry(v1alpha1.IncidentTypeDeviceFailed,
			gpuImpact("gpu-0", doubleBitECC), gpuImpact("gpu-1", doubleBitECC)))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)

		clk.SetTime(start.Add(time.Minute))
		setFailures(ctx, name, openEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-1", doubleBitECC)))
		pass(ctx, r, name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(And(
			HaveField("Status", corev1.ConditionTrue),
			HaveField("Message", "GPU gpu-1: GpuDoubleBitEccError (recovery: COMPONENT_RESET)"),
			HaveField("LastTransitionTime", at(start))))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestUpdateNodeCondition_NewCondition
	It("opens the condition again for a new failure after the end of the earlier one", func(ctx SpecContext) {
		name := uniqueName("again")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolvedEntry(v1alpha1.IncidentTypeNodeFailed))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status",
			corev1.ConditionFalse))

		clk.SetTime(start.Add(time.Hour))
		setFailures(ctx, name, nodeFailure(name))
		pass(ctx, r, name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
			HaveField("Status", corev1.ConditionTrue),
			HaveField("LastTransitionTime", at(start.Add(time.Hour)))))
	})
})
