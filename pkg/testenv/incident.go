package testenv

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// fullNode is the name of the Node of FullIncident, and the name of the Incident.
const fullNode = "node-full"

// FullIncident returns an Incident with a value in each field: the metadata, two failures, and the full status.
func FullIncident() *v1alpha1.Incident {
	at := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))
	condition := func(conditionType string) metav1.Condition {
		return metav1.Condition{Type: conditionType, Status: metav1.ConditionTrue, ObservedGeneration: 3,
			LastTransitionTime: at, Reason: v1alpha1.ReasonSucceeded, Message: conditionType + " by the spec"}
	}
	gpu := v1alpha1.EntitySelector{Kind: "gpu", Match: "GPU-0"}

	return &v1alpha1.Incident{
		TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Incident"},
		ObjectMeta: metav1.ObjectMeta{
			Name:              fullNode,
			UID:               "incident-uid",
			ResourceVersion:   "42",
			Generation:        3,
			CreationTimestamp: at,
			DeletionTimestamp: &at,
			Labels:            map[string]string{"example.com/pool": "training"},
			Annotations: map[string]string{"example.com/note": "large",
				tracing.Annotation: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
			Finalizers: []string{"example.com/finalizer", v1alpha1.NodeConditionsFinalizer},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: fullNode,
				UID: "node-uid"}},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "incident-service",
				Operation: metav1.ManagedFieldsOperationUpdate, FieldsType: "FieldsV1",
				FieldsV1: metav1.NewFieldsV1(`{"f:spec":{"f:incidents":{}}}`)}},
		},
		Spec: v1alpha1.IncidentSpec{
			ResponsePaused: true,
			NodeMeta:       &v1alpha1.NodeMeta{Name: fullNode, UID: "node-uid"},
			Incidents: []v1alpha1.IncidentEntry{
				{
					Type: v1alpha1.IncidentTypeDeviceFailed,
					Impact: []v1alpha1.Impact{{Entity: v1alpha1.EntityOf(gpu),
						Reason: "system:serviceaccount:monitors:gpu-monitor/GpuXidError", AutoResolveOnValidation: true,
						RecoveryLadder: []v1alpha1.RecoveryStep{
							{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
							{Scope: v1alpha1.ScopeNode, Action: "RESTART_BM"},
						}}},
				},
				{
					Type:     v1alpha1.IncidentTypeNodeDegraded,
					Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: fullNode},
					Impact: []v1alpha1.Impact{{Reason: "system:serviceaccount:monitors:nic-monitor/NicLinkDown",
						Resolved: true, RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
							Action: "CONTACT_SUPPORT"}}}},
				},
			},
		},
		Status: v1alpha1.IncidentStatus{
			Conditions: []metav1.Condition{condition(v1alpha1.ConditionQuarantined),
				condition(v1alpha1.ConditionDrained), condition(v1alpha1.ConditionRemediated)},
			Quarantine: &v1alpha1.QuarantineStatus{Plan: &v1alpha1.QuarantinePlan{
				Operation: v1alpha1.QuarantineOperationQuarantine, Type: v1alpha1.IncidentTypeDeviceFailed,
				Cordon: &v1alpha1.Cordon{},
				Taints: []v1alpha1.QuarantineTaint{{Key: "example.com/quarantined", Value: "true",
					Effect: corev1.TaintEffectNoSchedule}},
				Labels: []v1alpha1.QuarantineLabel{{Key: "example.com/state", Value: "quarantined"}}},
				ObservedGeneration: 3},
			Drain: &v1alpha1.DrainStatus{Plan: &v1alpha1.DrainPlan{Type: v1alpha1.IncidentTypeDeviceFailed,
				Devices: []v1alpha1.EntitySelector{gpu},
				Policies: []v1alpha1.PodPolicy{{Namespaces: []string{"training-*"}, OwnerKinds: []string{"Job"},
					PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "trainer"}},
					Mode:        v1alpha1.DrainModeDeleteAfterTimeout, Timeout: &metav1.Duration{Duration: time.Hour},
					OnlyPodRequestingDevices: true}}}, ObservedGeneration: 3},
			Remediation: &v1alpha1.RemediationStatus{Plan: &v1alpha1.RemediationPlan{
				Type: v1alpha1.IncidentTypeDeviceFailed,
				Targets: []v1alpha1.RemediationTarget{{Entity: gpu,
					Ladder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}},
				Parameters: map[string]string{"timeout": "10m"}, Tests: []string{"dcgm-diag"}},
				ObservedGeneration: 3},
		},
	}
}
