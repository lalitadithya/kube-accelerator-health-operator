package controller

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// rowRemapFailure is a long reason of a GPU, near the limit of 32 characters, for the specs of the message limit.
const rowRemapFailure = "GpuDoubleBitEccRowRemapFailure"

// gpuImpacts returns the impacts of count GPUs, each with a long ID and a long reason, as a GPU storm on a large node.
func gpuImpacts(count int) []v1alpha1.Impact {
	impacts := make([]v1alpha1.Impact, 0, count)
	for i := range count {
		impacts = append(impacts, gpuImpact(fmt.Sprintf(
			"gpu-%02d-8614c5d9-371d-1d8a-9bab-78d043442700-pci-0000:3b:00.0-numa-1", i), rowRemapFailure))
	}

	return impacts
}

var _ = Describe("The conditions of the open failures", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeConditionUpdate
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
	It("applies each type of failure to its own condition: failed and degraded, of the node and of a device",
		func(ctx SpecContext) {
			name := uniqueName("types")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID,
				nodeFailure(name),
				nodeEntry(v1alpha1.IncidentTypeNodeDegraded, name, nodeImpact(thermal)),
				deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", doubleBitECC)),
				resolved(deviceEntry(v1alpha1.IncidentTypeDeviceDegraded, gpuImpact("gpu-1", thermal))))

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
					HaveField("Message", "gpu gpu-0: GpuDoubleBitEccError (recovery: COMPONENT_RESET)")),
				And(HaveField("Type", corev1.NodeConditionType("DeviceDegraded")),
					HaveField("Status", corev1.ConditionFalse),
					HaveField("Reason", ReasonFailureResolved),
					HaveField("Message", "Resolved")),
			))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_MultipleEntities
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_SharedEntityIsNotTheSameFault
	It("names the entity of each open impact with its reason and its first action, in the order of the Incident",
		func(ctx SpecContext) {
			name := uniqueName("entities")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID,
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, nodeImpact(fellOffBus), nodeImpact("XID79")),
				deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-1", "XID48"),
					gpuImpact("gpu-0", doubleBitECC), gpuImpact("gpu-1", "XID63"),
					v1alpha1.Impact{Entity: "nic/mlx5_0", Reason: "LinkDown", Agent: gpuMonitor}))

			applied(ctx, newReconciler(cached, newClock()), name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Message",
				"Node "+name+": DeviceFellOffBus (recovery: REBOOT); Node "+name+": XID79 (recovery: REBOOT)"))
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Message",
				"gpu gpu-1: XID48 (recovery: COMPONENT_RESET); gpu gpu-0: GpuDoubleBitEccError (recovery: "+
					"COMPONENT_RESET); gpu gpu-1: XID63 (recovery: COMPONENT_RESET); nic mlx5_0: LinkDown"))
		})

	It("applies, changes and removes the conditions and the state label of an Incident whose response is paused",
		func(ctx SpecContext) {
			name := uniqueName("paused")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			setPaused(ctx, name, true)
			recordStage(ctx, name, v1alpha1.ConditionQuarantined, v1alpha1.ReasonSucceeded,
				getIncident(ctx, name).Generation)
			r := newReconciler(cached, newClock())

			applied(ctx, r, name)
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status",
				corev1.ConditionTrue))
			pass(ctx, r, name)
			Expect(stateOf(ctx, name)).To(Equal(v1alpha1.NodeStateQuarantined))

			setFailures(ctx, name, resolved(nodeFailure(name)))
			pass(ctx, r, name)
			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status",
				corev1.ConditionFalse))

			deleteIncident(ctx, name)
			removal(ctx, r, name)
			removal(ctx, r, name)
			pass(ctx, r, name)

			Expect(gone(ctx, name)).To(BeTrue())
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))
			Expect(getNode(ctx, name).Labels).NotTo(HaveKey(v1alpha1.NodeStateLabel))
		})

	It("removes the finalizer of a live Incident with no failure, after the removal of its conditions",
		func(ctx SpecContext) {
			name := uniqueName("no-failure")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			r := newReconciler(cached, newClock())
			applied(ctx, r, name)

			setFailures(ctx, name)
			removal(ctx, r, name)
			Expect(typesOf(ctx, name)).To(ConsistOf(corev1.NodeReady))

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).Finalizers).To(BeEmpty())
		})
})

var _ = Describe("The end of a failure", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_NodeConditionClear
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestUpdateNodeCondition_StatusChange
	It("sets the condition False with the reason FailureResolved, and sets its transition time", func(ctx SpecContext) {
		name := uniqueName("resolved")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, nodeFailure(name))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)

		clk.SetTime(start.Add(time.Hour))
		setFailures(ctx, name, resolved(nodeFailure(name)))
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
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestUpdateOnChange_NewFaultJoiningIsAChange
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_AddMessages
	It("keeps the transition time while the status stays, and moves the heartbeat time only with a change",
		func(ctx SpecContext) {
			name := uniqueName("times")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, nodeFailure(name))
			clk := newClock()
			r := newReconciler(cached, clk)
			applied(ctx, r, name)

			clk.SetTime(start.Add(time.Minute))
			setFailures(ctx, name, nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, nodeImpact(fellOffBus),
				nodeImpact("XID48")))
			pass(ctx, r, name)

			Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
				HaveField("LastTransitionTime", at(start)),
				HaveField("LastHeartbeatTime", at(start.Add(time.Minute)))))

			clk.SetTime(start.Add(2 * time.Minute))
			setFailures(ctx, name, nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, nodeImpact(fellOffBus),
				nodeImpact("XID48")), deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpact("gpu-0", doubleBitECC)))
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
	It("keeps the condition open while another entity of the type fails", func(ctx SpecContext) {
		name := uniqueName("partial")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
			gpuImpact("gpu-0", doubleBitECC), gpuImpact("gpu-1", doubleBitECC)))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)

		clk.SetTime(start.Add(time.Minute))
		setFailures(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
			resolvedImpact(gpuImpact("gpu-0", doubleBitECC)), gpuImpact("gpu-1", doubleBitECC)))
		pass(ctx, r, name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed)).To(And(
			HaveField("Status", corev1.ConditionTrue),
			HaveField("Message", "gpu gpu-1: GpuDoubleBitEccError (recovery: COMPONENT_RESET)"),
			HaveField("LastTransitionTime", at(start))))
	})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestUpdateNodeCondition_NewCondition
	It("opens the condition again for a new failure after the end of the earlier one", func(ctx SpecContext) {
		name := uniqueName("again")
		node := createNode(ctx, name)
		createIncident(ctx, name, node.UID, resolved(nodeFailure(name)))
		clk := newClock()
		r := newReconciler(cached, clk)
		applied(ctx, r, name)
		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Status",
			corev1.ConditionFalse))

		clk.SetTime(start.Add(time.Hour))
		failure := resolved(nodeFailure(name))
		failure.Impact = append(failure.Impact, nodeImpact("XID48"))
		setFailures(ctx, name, failure)
		pass(ctx, r, name)

		Expect(conditionOf(ctx, name, v1alpha1.IncidentTypeNodeFailed)).To(And(
			HaveField("Status", corev1.ConditionTrue),
			HaveField("Message", "Node "+name+": XID48 (recovery: REBOOT)"),
			HaveField("LastTransitionTime", at(start.Add(time.Hour)))))
	})
})

var _ = Describe("The message limit", func() {
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/process_node_events_truncation_test.go: TestTruncateConditionMessage_KeepsEveryEntryMatchable
	It("keeps the first entities whole within 1024 bytes, and counts the entities that do not fit",
		func(ctx SpecContext) {
			name := uniqueName("limit")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpacts(v1alpha1.MaxEntities)...))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			first := deviceEntry(v1alpha1.IncidentTypeDeviceFailed, gpuImpacts(1)...)
			Expect(text).To(HavePrefix(message(&first)))
			Expect(text).To(MatchRegexp(
				`; gpu gpu-\d\d-[^;]+ \(recovery: COMPONENT_RESET\); \d+ more in the Incident$`))

			kept := strings.Count(text, "gpu gpu-")
			Expect(text).To(HaveSuffix(fmt.Sprintf("; %d more in the Incident", v1alpha1.MaxEntities-kept)))
		})

	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_platform_connector_test.go: TestTruncateConditionMessage_EntityIdentifierPreservation
	// NVSentinel: platform-connectors/pkg/connectors/kubernetes/k8s_connector_envtest_test.go: TestK8sConnector_WithEnvtest_SpecialCharactersInMessage
	It("cuts an entity that alone does not fit at a rune boundary, and never writes an empty message",
		func(ctx SpecContext) {
			name := uniqueName("one-long")
			node := createNode(ctx, name)
			device := strings.Repeat("Ünï€€€€", 61)
			Expect(len(device)).To(BeNumerically(">", MaxMessageLength))

			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				gpuImpact(device, doubleBitECC), gpuImpact("gpu-1", doubleBitECC)))

			applied(ctx, newReconciler(cached, newClock()), name)

			text := conditionOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed).Message
			Expect(len(text)).To(BeNumerically("<=", MaxMessageLength))
			Expect(utf8.ValidString(text)).To(BeTrue())
			Expect(text).To(And(HavePrefix("gpu Ünï€€€€Ünï€€€€"), HaveSuffix("...; 1 more in the Incident")))
		})
})
