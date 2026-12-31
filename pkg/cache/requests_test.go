package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentOwner is the owner reference of a request of the Incident of the node node-a.
func incidentOwner() []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion:         incidentv1alpha1.GroupVersion.String(),
		Kind:               incidentv1alpha1.IncidentKind,
		Name:               "node-a",
		UID:                "incident-uid",
		Controller:         new(true),
		BlockOwnerDeletion: new(true),
	}}
}

// incidentRef is the reference of a request to the Incident of the node node-a.
func incidentRef() corev1.TypedObjectReference {
	return corev1.TypedObjectReference{
		APIGroup: new(incidentv1alpha1.GroupVersion.Group),
		Kind:     incidentv1alpha1.IncidentKind,
		Name:     "node-a",
	}
}

// richRemediationRequest returns a RemediationRequest of a reset of a GPU with each field that the transform reads.
func richRemediationRequest() *incidentv1alpha1.RemediationRequest {
	return &incidentv1alpha1.RemediationRequest{
		TypeMeta: metav1.TypeMeta{Kind: "RemediationRequest", APIVersion: incidentv1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "node-a-gpu-0-component-reset",
			UID:               "request-uid",
			ResourceVersion:   "17",
			Generation:        1,
			CreationTimestamp: created,
			DeletionTimestamp: &deleted,
			Labels:            map[string]string{"example.com/pool": "training"},
			Annotations:       map[string]string{incidentv1alpha1.TraceparentAnnotation: traceparent},
			OwnerReferences:   incidentOwner(),
			ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "remediation"}},
		},
		Spec: incidentv1alpha1.RemediationRequestSpec{
			IncidentRef:    incidentRef(),
			ImpactSelector: incidentv1alpha1.EntitySelector{Kind: "gpu", Match: "GPU-0"},
			RecoveryAction: "COMPONENT_RESET",
			Parameters:     map[string]string{"timeout": "10m"},
		},
		Status: incidentv1alpha1.RemediationRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:               incidentv1alpha1.ConditionAccepted,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: changed,
					Reason:             "Accepted",
					Message:            "The plugin accepted the reset of GPU-0",
				},
				{
					Type:               incidentv1alpha1.ConditionCoolOff,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: changed,
					Reason:             incidentv1alpha1.ReasonCoolOffSuccess,
					Message:            "The impact of GPU-0 resolved in the cool-down",
				},
			},
		},
	}
}

// richValidationRequest returns a ValidationRequest of a failed test with each field that the transform reads.
func richValidationRequest() *incidentv1alpha1.ValidationRequest {
	return &incidentv1alpha1.ValidationRequest{
		TypeMeta: metav1.TypeMeta{Kind: "ValidationRequest", APIVersion: incidentv1alpha1.GroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "node-a-gpu-0-component-reset",
			UID:               "validation-uid",
			ResourceVersion:   "18",
			Generation:        2,
			CreationTimestamp: created,
			Labels:            map[string]string{"example.com/pool": "training"},
			Annotations: map[string]string{
				incidentv1alpha1.TraceparentAnnotation: traceparent,
				"example.com/note":                     "dropped",
			},
			OwnerReferences: incidentOwner(),
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "validation"}},
		},
		Spec: incidentv1alpha1.ValidationRequestSpec{
			Targets: []incidentv1alpha1.ValidationTarget{
				{Name: "node-a", Device: &incidentv1alpha1.EntitySelector{Kind: "gpu", Match: "GPU-0"}},
				{Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNodeGroup, Match: "rack=rack-10"}},
			},
			Tests:             []string{"dcgm-diag-r2"},
			Trigger:           incidentv1alpha1.ValidationTriggerRevalidation,
			IncidentRef:       new(incidentRef()),
			PriorityClassName: "system-node-critical",
			PublishIncident:   true,
			LocalizeFaults:    true,
			LocalizeBy:        []string{"example.com/rack"},
		},
		Status: incidentv1alpha1.ValidationRequestStatus{
			Phase:          incidentv1alpha1.ValidationPhaseFailed,
			StartTime:      &created,
			CompletionTime: &changed,
			TestGroups: []incidentv1alpha1.TestGroupStatus{{
				Name:   "dcgm-diag-r2-group-0",
				Target: "node-a",
				Tests:  []string{"dcgm-diag-r2"},
				Nodes:  []string{"node-a"},
				Phase:  incidentv1alpha1.ValidationPhaseFailed,
				Attempts: []incidentv1alpha1.AttemptStatus{{
					ObjectName:       "node-a-gpu-0-dcgm-diag-r2-group-0-1",
					ObjectAPIVersion: "batch/v1",
					ObjectKind:       "Job",
					Phase:            incidentv1alpha1.ValidationPhaseFailed,
					FailureReason:    incidentv1alpha1.ValidationFailureTestFailed,
					FailedNodes:      []string{"node-a"},
					StartTime:        &created,
					EndTime:          &changed,
				}},
				Conditions: []metav1.Condition{{
					Type:               incidentv1alpha1.ConditionEnvironmentReady,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: created,
					Reason:             "Prepared",
					Message:            "Prepared the run of node-a",
				}},
				Patch: &runtime.RawExtension{Raw: []byte(`{"spec":{"priorityClassName":"high"}}`)},
			}},
			Results: []incidentv1alpha1.ValidationResult{{
				Target:    "node-a",
				Test:      "dcgm-diag-r2",
				Outcome:   incidentv1alpha1.ValidationOutcomeFailed,
				ErrorCode: "DCGM_FR_XID_ERROR",
				Metrics:   map[string]string{"duration_s": "312"},
				Message:   "XID 79 on GPU-0",
			}},
			Skipped: &incidentv1alpha1.SkippedStatus{Nodes: []string{"node-b"}, Tests: []string{"nccl-allreduce"}},
			Conditions: []metav1.Condition{{
				Type:               "Complete",
				Status:             metav1.ConditionTrue,
				LastTransitionTime: changed,
				Reason:             "TestsFailed",
				Message:            "The test dcgm-diag-r2 failed on node-a",
			}},
		},
	}
}

var _ = Describe("The transforms of the requests, which the stages read", func() {
	It("keep of a RemediationRequest the fields that the remediation reads, with no incidentRef, with one copy of each "+
		"string of a small set for all the requests",
		func() {
			remediationRequest := richRemediationRequest()
			first, second := decodedTwice(remediationRequest)

			keptFirst, err := remediationRequestTransform(first)
			Expect(err).NotTo(HaveOccurred())

			keptSecond, err := remediationRequestTransform(second)
			Expect(err).NotTo(HaveOccurred())

			Expect(keptFirst).To(Equal(&incidentv1alpha1.RemediationRequest{
				TypeMeta: remediationRequest.TypeMeta,
				ObjectMeta: metav1.ObjectMeta{
					Name:              "node-a-gpu-0-component-reset",
					UID:               "request-uid",
					ResourceVersion:   "17",
					DeletionTimestamp: &deleted,
					OwnerReferences:   incidentOwner(),
				},
				Spec: incidentv1alpha1.RemediationRequestSpec{
					ImpactSelector: remediationRequest.Spec.ImpactSelector,
					RecoveryAction: "COMPONENT_RESET",
				},
				Status: remediationRequest.Status,
			}))

			expectShared(
				keptFirst,
				keptSecond,
				"ObjectMeta.Name",
				"ObjectMeta.UID",
				"ObjectMeta.ResourceVersion",
				"ObjectMeta.OwnerReferences.Name",
				"ObjectMeta.OwnerReferences.UID",
				"Spec.ImpactSelector.Match",
				"Status.Conditions.Message",
			)
		})

	It("keep of a ValidationRequest each field but its labels, other annotations, managed fields and incidentRef, with "+
		"one copy of each string of a small set for all the requests",
		func() {
			validationRequest := richValidationRequest()
			first, second := decodedTwice(validationRequest)

			keptFirst, err := validationRequestTransform(first)
			Expect(err).NotTo(HaveOccurred())

			keptSecond, err := validationRequestTransform(second)
			Expect(err).NotTo(HaveOccurred())

			kept := richValidationRequest()
			kept.Labels = nil
			kept.Annotations = map[string]string{incidentv1alpha1.TraceparentAnnotation: traceparent}
			kept.ManagedFields = nil
			kept.Spec.IncidentRef = nil
			Expect(keptFirst).To(Equal(kept))

			expectShared(
				keptFirst,
				keptSecond,
				"ObjectMeta.Name",
				"ObjectMeta.UID",
				"ObjectMeta.ResourceVersion",
				"ObjectMeta.Annotations{value}",
				"ObjectMeta.OwnerReferences.Name",
				"ObjectMeta.OwnerReferences.UID",
				"Spec.Targets.Name",
				"Spec.Targets.Selector.Match",
				"Spec.Targets.Device.Match",
				"Status.TestGroups.Name",
				"Status.TestGroups.Target",
				"Status.TestGroups.Nodes",
				"Status.TestGroups.Attempts.ObjectName",
				"Status.TestGroups.Attempts.FailedNodes",
				"Status.TestGroups.Conditions.Message",
				"Status.Results.Target",
				"Status.Results.ErrorCode",
				"Status.Results.Metrics{key}",
				"Status.Results.Metrics{value}",
				"Status.Results.Message",
				"Status.Skipped.Nodes",
				"Status.Conditions.Message",
			)
		})
})
