package stage

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// withCondition returns an Incident of generation with a condition Drained of observedGeneration.
func withCondition(generation, observedGeneration int64) *v1alpha1.Incident {
	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", Generation: generation},
		Status: v1alpha1.IncidentStatus{Conditions: []metav1.Condition{{
			Type: v1alpha1.ConditionDrained, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded,
			Message: "Drained the node", ObservedGeneration: observedGeneration,
		}}},
	}
}

// The reasons and the reporter of the impacts of the specs.
const (
	// xidReason is the reason of a fault that a GPU reports with an XID.
	xidReason = "GpuXidError"
	// thermalReason is the reason of a fault of a GPU that is too hot.
	thermalReason = "ThermalLimitReached"
	// reporter is the agent that owns the impacts of the specs: the username of the service account of its token.
	reporter = "system:serviceaccount:monitors:gpu-monitor"
)

// gpu returns the selector of the GPU name.
func gpu(name string) v1alpha1.EntitySelector {
	return v1alpha1.EntitySelector{Kind: "gpu", Match: name}
}

// failure returns an entry of the type with impacts; a node or a node-group entry selects node.
func failure(entryType v1alpha1.IncidentType, node string, impacts ...v1alpha1.Impact) v1alpha1.IncidentEntry {
	entry := v1alpha1.IncidentEntry{Type: entryType, Impact: impacts}
	if entryType == v1alpha1.IncidentTypeDeviceFailed || entryType == v1alpha1.IncidentTypeDeviceDegraded {
		return entry
	}

	kind := v1alpha1.EntityKindNode
	if entryType == v1alpha1.IncidentTypeNodeGroupFailed || entryType == v1alpha1.IncidentTypeNodeGroupDegraded {
		kind = v1alpha1.EntityKindNodeGroup
	}

	entry.Selector = &v1alpha1.EntitySelector{Kind: kind, Match: node}

	return entry
}

// deviceFault returns an open impact of reason on the GPU named name, whose recovery is a reset of the GPU.
func deviceFault(name, reason string) v1alpha1.Impact {
	return v1alpha1.Impact{Entity: v1alpha1.EntityOf(gpu(name)), Reason: reporter + "/" + reason,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}
}

// nodeFault returns an open impact of reason on the entity of its entry, whose recovery starts with step.
func nodeFault(reason string, step v1alpha1.RecoveryStep) v1alpha1.Impact {
	return v1alpha1.Impact{Reason: reporter + "/" + reason, RecoveryLadder: []v1alpha1.RecoveryStep{step}}
}

// resolved returns entry with each of its impacts resolved.
func resolved(entry v1alpha1.IncidentEntry) v1alpha1.IncidentEntry {
	entry.Impact = slices.Clone(entry.Impact)
	for i := range entry.Impact {
		entry.Impact[i].Resolved = true
	}

	return entry
}

// reboot is the first recovery step of a reboot of the node.
var reboot = v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}

var _ = Describe("The generation of the condition of a stage", func() {
	It("is the generation of the condition, or of the Incident for a condition with none, also with no other change",
		func(ctx context.Context) {
			incident := createIncident(ctx, "record-generation")

			condition := quarantined(incident)
			condition.ObservedGeneration = 0

			_, err := Record(ctx, env.Client, incident, quarantineStage,
				&v1alpha1.IncidentStatus{Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}}, condition)
			Expect(err).NotTo(HaveOccurred())

			incident = getIncident(ctx, incident.Name)
			Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", incident.Generation))
			Expect(CaughtUp(incident, v1alpha1.ConditionQuarantined)).To(BeTrue())

			incident.Spec.Incidents[0].Impact[0].Resolved = true
			Expect(env.Client.Update(ctx, incident)).To(Succeed())

			incident = getIncident(ctx, incident.Name)
			current := CurrentCondition(incident, v1alpha1.ConditionQuarantined)
			Expect(CaughtUp(incident, v1alpha1.ConditionQuarantined)).To(BeFalse())
			Expect(ConditionChanged(incident, current)).To(BeFalse(), "a condition keeps its own generation")

			current.ObservedGeneration = 0
			Expect(ConditionChanged(incident, current)).To(BeTrue(), "a condition with no generation records")

			_, err = Record(ctx, env.Client, incident, quarantineStage,
				&v1alpha1.IncidentStatus{Quarantine: incident.Status.Quarantine}, current)
			Expect(err).NotTo(HaveOccurred())

			recorded := getIncident(ctx, incident.Name)
			Expect(recorded.Generation).To(Equal(incident.Generation), "a status write keeps the generation")
			Expect(CaughtUp(recorded, v1alpha1.ConditionQuarantined)).To(BeTrue())
			Expect(meta.FindStatusCondition(recorded.Status.Conditions, v1alpha1.ConditionQuarantined)).To(And(
				HaveField("LastTransitionTime", current.LastTransitionTime), HaveField("Message", "Quarantined")))
			Expect(ConditionChanged(recorded, current)).To(BeFalse())
		})
})

var _ = Describe("CaughtUp", func() {
	DescribeTable("reports whether the condition has the generation of the Incident",
		func(incident *v1alpha1.Incident, want bool) {
			Expect(CaughtUp(incident, v1alpha1.ConditionDrained)).To(Equal(want))
		},
		Entry("the same generation", withCondition(3, 3), true),
		Entry("an older generation", withCondition(3, 2), false),
		Entry("no condition of the type", &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Generation: 1}}, false),
	)
})

var _ = Describe("SelectedEntry", func() {
	deviceFailed := failure(v1alpha1.IncidentTypeDeviceFailed, "", deviceFault("gpu-0", xidReason))
	deviceDegraded := failure(v1alpha1.IncidentTypeDeviceDegraded, "", deviceFault("gpu-1", thermalReason))
	nodeDegraded := failure(v1alpha1.IncidentTypeNodeDegraded, "node-a", nodeFault(thermalReason, reboot))
	nodeResolved := resolved(failure(v1alpha1.IncidentTypeNodeFailed, "node-a", nodeFault(xidReason, reboot)))
	groupFailed := failure(v1alpha1.IncidentTypeNodeGroupFailed, "rack-1", nodeFault(xidReason, reboot))
	ended := nodeFault(xidReason, reboot)
	ended.Resolved = true
	partlyResolved := failure(v1alpha1.IncidentTypeNodeFailed, "node-a", ended, nodeFault(thermalReason, reboot))
	noImpact := failure(v1alpha1.IncidentTypeNodeFailed, "node-a")

	DescribeTable("returns the first entry with an open impact in the precedence order, else none for a release",
		func(entries []v1alpha1.IncidentEntry, want *v1alpha1.IncidentEntry) {
			Expect(SelectedEntry(&v1alpha1.IncidentSpec{Incidents: entries})).To(Equal(want))
		},
		Entry("the open entry of the highest scope", []v1alpha1.IncidentEntry{deviceFailed, nodeDegraded},
			&nodeDegraded),
		Entry("a Failed entry before a Degraded entry of the same scope",
			[]v1alpha1.IncidentEntry{deviceDegraded, deviceFailed}, &deviceFailed),
		Entry("an open failure of a device alone, with a resolved failure of the node",
			[]v1alpha1.IncidentEntry{nodeResolved, deviceFailed}, &deviceFailed),
		Entry("the failure of the node group before each other failure",
			[]v1alpha1.IncidentEntry{deviceDegraded, deviceFailed, nodeDegraded, groupFailed}, &groupFailed),
		Entry("an entry with one open impact among resolved impacts, which the plan covers in full",
			[]v1alpha1.IncidentEntry{deviceFailed, partlyResolved}, &partlyResolved),
		Entry("not an entry with no impact", []v1alpha1.IncidentEntry{noImpact, deviceDegraded}, &deviceDegraded),
		Entry("no open entry: none, for a release",
			[]v1alpha1.IncidentEntry{resolved(deviceFailed), nodeResolved}, (*v1alpha1.IncidentEntry)(nil)),
		Entry("no entry: none", []v1alpha1.IncidentEntry(nil), (*v1alpha1.IncidentEntry)(nil)),
	)
})

var _ = Describe("TypeRank", func() {
	DescribeTable("orders the types of two plans: a higher rank is an escalation, a lower rank a de-escalation",
		func(incidentType v1alpha1.IncidentType, want int) {
			Expect(TypeRank(incidentType)).To(Equal(want))
		},
		Entry("NodeGroupFailed", v1alpha1.IncidentTypeNodeGroupFailed, 6),
		Entry("NodeGroupDegraded", v1alpha1.IncidentTypeNodeGroupDegraded, 5),
		Entry("NodeFailed", v1alpha1.IncidentTypeNodeFailed, 4),
		Entry("NodeDegraded", v1alpha1.IncidentTypeNodeDegraded, 3),
		Entry("DeviceFailed", v1alpha1.IncidentTypeDeviceFailed, 2),
		Entry("DeviceDegraded", v1alpha1.IncidentTypeDeviceDegraded, 1),
		Entry("no type: the plan of a release, lower than each type", v1alpha1.IncidentType(""), 0),
		Entry("a type that the order does not have", v1alpha1.IncidentType("NotAType"), 0),
	)
})

var _ = Describe("ConditionChanged", func() {
	current := withCondition(3, 3).Status.Conditions[0]
	changed := func(update func(*metav1.Condition)) metav1.Condition {
		condition := current
		update(&condition)

		return condition
	}

	DescribeTable("reports whether step 5 records the condition",
		func(incident *v1alpha1.Incident, condition metav1.Condition, want bool) {
			Expect(ConditionChanged(incident, condition)).To(Equal(want))
		},
		Entry("the same condition of the same generation", withCondition(3, 3), current, false),
		Entry("the same condition of an older generation", withCondition(3, 2), current, true),
		Entry("another status", withCondition(3, 3),
			changed(func(c *metav1.Condition) { c.Status = metav1.ConditionFalse }), true),
		Entry("another reason", withCondition(3, 3),
			changed(func(c *metav1.Condition) { c.Reason = v1alpha1.ReasonSkipped }), true),
		Entry("another message", withCondition(3, 3),
			changed(func(c *metav1.Condition) { c.Message = "Drained the pods of GPU gpu-0" }), true),
		Entry("no current condition", &v1alpha1.Incident{}, current, true),
		Entry("a condition with no type", withCondition(3, 2), metav1.Condition{}, false),
	)
})

var _ = Describe("The scope of a drain", func() {
	withLadder := func(impact v1alpha1.Impact, steps ...v1alpha1.RecoveryStep) v1alpha1.Impact {
		impact.RecoveryLadder = steps

		return impact
	}
	ended := deviceFault("gpu-0", xidReason)
	ended.Resolved = true

	// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/built-in scoped action
	DescribeTable("reads only the failure",
		func(entry v1alpha1.IncidentEntry, want []v1alpha1.EntitySelector) {
			devices, err := DrainScope(&entry)
			Expect(err).NotTo(HaveOccurred())
			Expect(devices).To(Equal(want))
		},
		Entry("the devices of the entities of a failure of devices, once each, in the order of kind and match",
			failure(v1alpha1.IncidentTypeDeviceFailed, "", v1alpha1.Impact{Entity: "nic/mlx5_0",
				Reason: reporter + "/LinkDown"}, deviceFault("gpu-2", xidReason), deviceFault("gpu-0", xidReason),
				deviceFault("gpu-0", thermalReason)),
			[]v1alpha1.EntitySelector{gpu("gpu-0"), gpu("gpu-2"), {Kind: "nic", Match: "mlx5_0"}}),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/action that is not scoped drains the full node
		Entry("the whole node for a failure of the node",
			failure(v1alpha1.IncidentTypeNodeFailed, "node-a", nodeFault("KernelPanic", reboot)),
			[]v1alpha1.EntitySelector(nil)),
		Entry("the whole node for a failure of the node group",
			failure(v1alpha1.IncidentTypeNodeGroupDegraded, "rack-1", nodeFault(thermalReason, reboot)),
			[]v1alpha1.EntitySelector(nil)),
		Entry("the whole node for a failure of the node whose impacts are all resolved",
			resolved(failure(v1alpha1.IncidentTypeNodeFailed, "node-a", nodeFault(xidReason, reboot))),
			[]v1alpha1.EntitySelector(nil)),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		Entry("the whole node for a fault of a device whose recovery starts with a reboot of the node: the API "+
			"server puts it in the entry of the node",
			failure(v1alpha1.IncidentTypeNodeFailed, "node-a", nodeFault(xidReason, reboot)),
			[]v1alpha1.EntitySelector(nil)),
		Entry("the whole node for a recovery at the scope of a node group: the API server puts it in the entry of the "+
			"node",
			failure(v1alpha1.IncidentTypeNodeFailed, "node-a",
				nodeFault(xidReason, v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNodeGroup, Action: "REPLACE_RACK"})),
			[]v1alpha1.EntitySelector(nil)),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain covers the action on the same entity
		Entry("the device for a recovery that starts with a reset of the device",
			failure(v1alpha1.IncidentTypeDeviceFailed, "", deviceFault("gpu-0", xidReason)),
			[]v1alpha1.EntitySelector{gpu("gpu-0")}),
		Entry("the device for a recovery that resets the device first and reboots the node next",
			failure(v1alpha1.IncidentTypeDeviceFailed, "", withLadder(deviceFault("gpu-0", xidReason),
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}, reboot)),
			[]v1alpha1.EntitySelector{gpu("gpu-0")}),
		Entry("the whole node for the action NONE at the scope of a node: NONE is an action as any other, and the API "+
			"server puts it in the entry of the node",
			failure(v1alpha1.IncidentTypeNodeFailed, "node-a",
				nodeFault(xidReason, v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: "NONE"})),
			[]v1alpha1.EntitySelector(nil)),
		Entry("the device for a recovery ladder with no action",
			failure(v1alpha1.IncidentTypeDeviceDegraded, "", withLadder(deviceFault("gpu-1", thermalReason))),
			[]v1alpha1.EntitySelector{gpu("gpu-1")}),
		Entry("the devices of the resolved and the open impacts of a failure of devices: a plan covers each impact",
			failure(v1alpha1.IncidentTypeDeviceFailed, "", ended, deviceFault("gpu-1", xidReason)),
			[]v1alpha1.EntitySelector{gpu("gpu-0"), gpu("gpu-1")}),
	)

	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/no entities at all
	It("is an error for a failure of devices with an impact with an empty entity, and not for a failure of the node",
		func() {
			unnamed := failure(v1alpha1.IncidentTypeDeviceDegraded, "", deviceFault("gpu-0", xidReason),
				v1alpha1.Impact{Entity: "", Reason: reporter + "/" + thermalReason})

			_, err := DrainScope(&unnamed)
			Expect(err).To(MatchError(ContainSubstring("the failure DeviceDegraded has an impact with no device")))

			node := failure(v1alpha1.IncidentTypeNodeDegraded, "node-a",
				v1alpha1.Impact{Entity: "", Reason: reporter + "/" + thermalReason})

			devices, err := DrainScope(&node)
			Expect(err).NotTo(HaveOccurred())
			Expect(devices).To(BeNil())
		})
})
