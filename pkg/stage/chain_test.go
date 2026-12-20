package stage

import (
	"context"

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

// gpuEntry returns an entry of the type with an impact on each GPU of gpus, whose recovery is a reset of the GPU.
func gpuEntry(entryType v1alpha1.IncidentType, status metav1.ConditionStatus, gpus ...string) v1alpha1.IncidentEntry {
	reset := v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}

	return withFirstStep(entryType, status, reset, gpus...)
}

// withFirstStep returns an entry with an impact on each GPU of gpus, with a recovery ladder of step when step is set.
func withFirstStep(entryType v1alpha1.IncidentType, status metav1.ConditionStatus, step v1alpha1.RecoveryStep,
	gpus ...string) v1alpha1.IncidentEntry {
	entry := v1alpha1.IncidentEntry{Type: entryType, Status: status}
	for _, gpu := range gpus {
		impact := v1alpha1.Impact{Selector: v1alpha1.EntitySelector{Kind: "GPU", Match: gpu}}
		if step != (v1alpha1.RecoveryStep{}) {
			impact.RecoveryLadder = []v1alpha1.RecoveryStep{step}
		}

		entry.Impact = append(entry.Impact, impact)
	}

	return entry
}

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

			incident.Spec.Incidents[0].Message = "XID 79"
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

var _ = Describe("IncidentEntryToReconcile", func() {
	entry := func(entryType v1alpha1.IncidentType, status metav1.ConditionStatus) v1alpha1.IncidentEntry {
		return v1alpha1.IncidentEntry{Type: entryType, Status: status,
			Message: string(entryType) + " " + string(status)}
	}
	deviceFailed, deviceDegraded := entry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue),
		entry(v1alpha1.IncidentTypeDeviceDegraded, metav1.ConditionTrue)
	nodeDegraded, nodeResolved := entry(v1alpha1.IncidentTypeNodeDegraded, metav1.ConditionTrue),
		entry(v1alpha1.IncidentTypeNodeFailed, metav1.ConditionFalse)
	deviceResolved := entry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionFalse)

	DescribeTable("returns the open entry of the highest scope alone, else each entry of the spec",
		func(entries, want []v1alpha1.IncidentEntry) {
			got := make([]v1alpha1.IncidentEntry, 0, len(want))
			for _, entry := range IncidentEntryToReconcile(&v1alpha1.IncidentSpec{Incidents: entries}) {
				got = append(got, *entry)
			}

			Expect(got).To(Equal(want))
		},
		Entry("the open entry of the highest scope", []v1alpha1.IncidentEntry{deviceFailed, nodeDegraded},
			[]v1alpha1.IncidentEntry{nodeDegraded}),
		Entry("a Failed entry before a Degraded entry of the same scope",
			[]v1alpha1.IncidentEntry{deviceDegraded, deviceFailed}, []v1alpha1.IncidentEntry{deviceFailed}),
		Entry("an open failure of a device alone, with a resolved failure of the node",
			[]v1alpha1.IncidentEntry{nodeResolved, deviceFailed}, []v1alpha1.IncidentEntry{deviceFailed}),
		Entry("no open entry: each entry of the spec", []v1alpha1.IncidentEntry{deviceResolved, nodeResolved},
			[]v1alpha1.IncidentEntry{deviceResolved, nodeResolved}),
		Entry("no entry: none", []v1alpha1.IncidentEntry(nil), []v1alpha1.IncidentEntry{}),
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
	gpu := func(name string) v1alpha1.EntitySelector { return v1alpha1.EntitySelector{Kind: "GPU", Match: name} }

	// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/built-in scoped action
	DescribeTable("reads only the spec",
		func(entries []v1alpha1.IncidentEntry, wantDevices []v1alpha1.EntitySelector, wantFull bool) {
			devices, full, err := DrainScope(entries)
			Expect(err).NotTo(HaveOccurred())
			Expect(devices).To(Equal(wantDevices))
			Expect(full).To(Equal(wantFull))
			Expect(NeedsFullDrain(entries)).To(Equal(wantFull))
		},
		Entry("the failed devices of the failures of devices, once each and in order",
			[]v1alpha1.IncidentEntry{
				gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue, "gpu-2", "gpu-0"),
				gpuEntry(v1alpha1.IncidentTypeDeviceDegraded, metav1.ConditionTrue, "gpu-0"),
			},
			[]v1alpha1.EntitySelector{gpu("gpu-0"), gpu("gpu-2")}, false),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestPartialDrainEntity_UsesScopedActions/action that is not scoped drains the full node
		Entry("the whole node for a failure of the node",
			[]v1alpha1.IncidentEntry{
				gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue, "gpu-0"),
				gpuEntry(v1alpha1.IncidentTypeNodeFailed, metav1.ConditionTrue, "gpu-1"),
			},
			[]v1alpha1.EntitySelector(nil), true),
		Entry("the whole node for an impact on the node",
			[]v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionTrue,
				Impact: []v1alpha1.Impact{{Selector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode,
					Match: "node-a"}}}}},
			[]v1alpha1.EntitySelector(nil), true),
		Entry("the whole node for a resolved failure of the node: its type stays in the spec",
			[]v1alpha1.IncidentEntry{
				{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionFalse},
				{Type: v1alpha1.IncidentTypeDeviceFailed, Status: metav1.ConditionFalse},
			},
			[]v1alpha1.EntitySelector(nil), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain does not cover an action on the full node
		Entry("the whole node for a failure of a device whose recovery starts with a reboot of the node",
			[]v1alpha1.IncidentEntry{withFirstStep(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue,
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}, "gpu-0")},
			[]v1alpha1.EntitySelector(nil), true),
		Entry("the whole node for a recovery at the scope of a node group",
			[]v1alpha1.IncidentEntry{withFirstStep(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue,
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNodeGroup, Action: "REPLACE_RACK"}, "gpu-0")},
			[]v1alpha1.EntitySelector(nil), true),
		// NVSentinel: fault-remediation/pkg/reconciler/drain_scope_test.go: TestDrainCoversAction/partial drain covers the action on the same entity
		Entry("the device for a recovery that starts with a reset of the device",
			[]v1alpha1.IncidentEntry{gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue, "gpu-0")},
			[]v1alpha1.EntitySelector{gpu("gpu-0")}, false),
		Entry("the whole node for the action NONE at the scope of a node: NONE is an action as any other",
			[]v1alpha1.IncidentEntry{withFirstStep(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue,
				v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode, Action: "NONE"}, "gpu-0")},
			[]v1alpha1.EntitySelector(nil), true),
		Entry("the device for a recovery ladder with no action",
			[]v1alpha1.IncidentEntry{withFirstStep(v1alpha1.IncidentTypeDeviceDegraded, metav1.ConditionTrue,
				v1alpha1.RecoveryStep{}, "gpu-1")},
			[]v1alpha1.EntitySelector{gpu("gpu-1")}, false),
		Entry("the device of a resolved failure of a device, which keeps its impact",
			[]v1alpha1.IncidentEntry{gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionFalse, "gpu-0")},
			[]v1alpha1.EntitySelector{gpu("gpu-0")}, false),
		Entry("no device and no full drain for no failure", []v1alpha1.IncidentEntry(nil),
			[]v1alpha1.EntitySelector(nil), false),
	)

	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestDrainScopeFor_VaryingEventShapes_ReturnsEntityAndMatchingScope/no entities at all
	It("is an error for an open failure of a device that names no device, unless the node needs a full drain", func() {
		unnamed := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceDegraded, Status: metav1.ConditionUnknown}

		_, _, err := DrainScope([]v1alpha1.IncidentEntry{
			gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue, "gpu-0"), unnamed,
		})
		Expect(err).To(MatchError(ContainSubstring("the open failure DeviceDegraded names no device")))

		devices, full, err := DrainScope([]v1alpha1.IncidentEntry{
			unnamed, gpuEntry(v1alpha1.IncidentTypeNodeDegraded, metav1.ConditionTrue),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(devices).To(BeNil())
		Expect(full).To(BeTrue())
	})

	It("reads the open failures of the spec: the entries with the status True or Unknown", func() {
		open := gpuEntry(v1alpha1.IncidentTypeDeviceFailed, metav1.ConditionTrue, "gpu-0")
		unknown := gpuEntry(v1alpha1.IncidentTypeDeviceDegraded, metav1.ConditionUnknown, "gpu-1")
		resolved := v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionFalse}

		Expect(OpenEntries(&v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{open, resolved, unknown}})).To(
			Equal([]v1alpha1.IncidentEntry{open, unknown}))
	})
})
