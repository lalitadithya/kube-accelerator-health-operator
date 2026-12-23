package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// traceparent is the trace context of the objects of the specs of the shared strings.
const traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

// The times of the objects of the specs of the shared strings, in whole seconds, as JSON keeps them.
var (
	// created is the creation time of the objects.
	created = metav1.Unix(1766484000, 0)
	// changed is the last change of the conditions of the objects.
	changed = metav1.Unix(1766485800, 0)
	// deleted is the deletion time of the objects.
	deleted = metav1.Unix(1766487600, 0)
)

// gpuLadder is the recovery ladder of the GPU faults of the specs.
func gpuLadder() []v1alpha1.RecoveryStep {
	return []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
		{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}
}

// stageRequests are the requests of a stage of the Incident of the specs: an escalation of a GPU fault.
func stageRequests() []v1alpha1.StageRequest {
	return []v1alpha1.StageRequest{{Type: v1alpha1.StageRequestEscalation,
		IncidentType: v1alpha1.IncidentTypeDeviceFailed, Agent: "monitors/gpu-health", Entity: "gpu/GPU-0",
		Reason: "GpuXidError"}}
}

// richIncident returns an Incident of two GPU faults and a node fault with each field that the transform reads.
func richIncident() *v1alpha1.Incident {
	return &v1alpha1.Incident{
		TypeMeta: metav1.TypeMeta{Kind: "Incident", APIVersion: v1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "incident-uid", ResourceVersion: "42", Generation: 7,
			CreationTimestamp: created, DeletionTimestamp: &deleted,
			Labels:      map[string]string{"example.com/pool": "training"},
			Annotations: map[string]string{tracing.Annotation: traceparent, "example.com/note": "dropped"},
			Finalizers:  []string{"example.com/hold", v1alpha1.NodeConditionsFinalizer},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: "node-a",
				UID: "node-uid"}},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "monitors/gpu-health",
				Operation: metav1.ManagedFieldsOperationApply}}},
		Spec: v1alpha1.IncidentSpec{
			ResponsePaused: true,
			Incidents: []v1alpha1.IncidentEntry{
				{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{
					{Entity: "gpu/GPU-0", Reason: "GpuXidError", Agent: "monitors/gpu-health",
						RecoveryLadder: gpuLadder(), ValidationTests: []string{"dcgm-diag-r2"}},
					{Entity: "gpu/GPU-1", Reason: "GpuXidError", Agent: "monitors/gpu-health",
						RecoveryLadder: gpuLadder(), Resolved: true, ValidationTests: []string{"dcgm-diag-r2"}},
				}},
				{Type: v1alpha1.IncidentTypeNodeFailed, Selector: &v1alpha1.EntitySelector{Kind: "Node",
					Match: "node-a"}, Impact: []v1alpha1.Impact{{Reason: "KernelPanic", Agent: "monitors/node-health",
					RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}}}},
			},
			NodeMeta: &v1alpha1.NodeMeta{Name: "node-a", UID: "node-uid"},
		},
		Status: v1alpha1.IncidentStatus{
			Conditions: []metav1.Condition{
				{Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, ObservedGeneration: 7,
					LastTransitionTime: changed, Reason: v1alpha1.ReasonSucceeded, Message: "Quarantined node-a"},
				{Type: v1alpha1.ConditionRemediated, Status: metav1.ConditionFalse, ObservedGeneration: 7,
					LastTransitionTime: changed, Reason: v1alpha1.ReasonInProgress, Message: "Resetting GPU-0"},
			},
			Quarantine: &v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
				Operation: v1alpha1.QuarantineOperationQuarantine, Type: v1alpha1.IncidentTypeDeviceFailed,
				Cordon: &v1alpha1.Cordon{}, Taints: []v1alpha1.QuarantineTaint{{Key: "example.com/quarantine",
					Value: "gpu", Effect: corev1.TaintEffectNoSchedule}},
				Labels: []v1alpha1.QuarantineLabel{{Key: "example.com/quarantined", Value: "true"}}},
				ObservedGeneration: 7, Requests: stageRequests()},
			Drain: &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{Type: v1alpha1.IncidentTypeDeviceFailed,
				Devices: []v1alpha1.EntitySelector{{Kind: "gpu", Match: "GPU-0"}},
				Policies: []v1alpha1.PodPolicy{{Namespaces: []string{"training-*"},
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "trainer"},
						MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "tier",
							Operator: metav1.LabelSelectorOpIn, Values: []string{"gold", "silver"}}}},
					OwnerKinds: []string{"Job"}, Mode: v1alpha1.DrainModeDeleteAfterTimeout,
					Timeout: &metav1.Duration{Duration: 5 * time.Minute}}}},
				ObservedGeneration: 7, Requests: stageRequests()},
			LogCollection: &v1alpha1.LogCollectionStatus{Plan: &v1alpha1.LogCollectionPlan{
				Type: v1alpha1.IncidentTypeDeviceFailed}, ObservedGeneration: 7},
			Remediation: &v1alpha1.RemediationStatus{Plan: &v1alpha1.RemediationPlan{
				Type: v1alpha1.IncidentTypeDeviceFailed, Targets: []v1alpha1.RemediationTarget{{
					Entity: v1alpha1.EntitySelector{Kind: "gpu", Match: "GPU-0"}, Ladder: gpuLadder(),
					Tests: []string{"dcgm-diag-r2"}}},
				Parameters: map[string]string{"timeout": "10m"}, Tests: []string{"nccl-allreduce"}},
				ObservedGeneration: 7, Requests: stageRequests()},
		},
	}
}

var _ = Describe("The transform of the Incidents, which the stages read", func() {
	It("keeps the fields that the stages read, with one copy of each string of a small set for all the Incidents",
		func() {
			incident := richIncident()
			first, second := decodedTwice(incident)

			keptFirst, err := incidentTransform(first)
			Expect(err).NotTo(HaveOccurred())

			keptSecond, err := incidentTransform(second)
			Expect(err).NotTo(HaveOccurred())

			Expect(keptFirst).To(Equal(&v1alpha1.Incident{
				TypeMeta: incident.TypeMeta,
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "incident-uid", ResourceVersion: "42",
					Generation: 7, CreationTimestamp: created, DeletionTimestamp: &deleted,
					Finalizers:  []string{v1alpha1.NodeConditionsFinalizer},
					Annotations: map[string]string{tracing.Annotation: traceparent}},
				Spec:   incident.Spec,
				Status: incident.Status,
			}))

			expectShared(keptFirst, keptSecond, "ObjectMeta.Name", "ObjectMeta.UID", "ObjectMeta.ResourceVersion",
				"ObjectMeta.Annotations{value}", "Spec.Incidents.Selector.Match", "Spec.Incidents.Impact.Entity",
				"Spec.NodeMeta.Name", "Spec.NodeMeta.UID", "Status.Conditions.Message",
				"Status.Quarantine.Requests.Entity", "Status.Drain.Plan.Devices.Match", "Status.Drain.Requests.Entity",
				"Status.Remediation.Plan.Targets.Entity.Match", "Status.Remediation.Requests.Entity")
		})
})
