package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The recovery action and the validation test of the specs.
const (
	// reboot is the recovery action of the specs.
	reboot = "REBOOT"
	// dcgmDiag is the name of the validation test of the specs.
	dcgmDiag = "dcgm-diag-test"
)

var _ = Describe("The view of the remediation controller", func() {
	It("keeps the spec, its own section and all the conditions, and drops the sections of the other stages", func() {
		full := testenv.FullIncident()

		kept, err := transformIncident(RemediationIncident)(full.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.Incident{
			TypeMeta: full.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{Name: full.Name, UID: full.UID, ResourceVersion: full.ResourceVersion,
				Generation: full.Generation, DeletionTimestamp: full.DeletionTimestamp,
				Annotations: tracing.OnlyAnnotation(full.Annotations)},
			Spec: v1alpha1.IncidentSpec{Incidents: full.Spec.Incidents},
			Status: v1alpha1.IncidentStatus{
				Conditions:  full.Status.Conditions,
				Remediation: full.Status.Remediation,
			},
		}))
		Expect(full.Status.Drain).NotTo(BeNil(), "the full Incident has a drain section to drop")
	})

	It("keeps the owner references, the target, the action and the conditions of a RemediationRequest, and drops the "+
		"others", func() {
		controller := true
		owner := metav1.OwnerReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Incident", Name: "node-a",
			UID: "incident-uid", Controller: &controller}
		conditions := []metav1.Condition{{Type: v1alpha1.ConditionSucceeded, Status: metav1.ConditionTrue,
			Reason: "Rebooted"}}
		request := &v1alpha1.RemediationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0-reboot", UID: "request-uid", ResourceVersion: "9",
				CreationTimestamp: metav1.Now(), Labels: map[string]string{"a": "b"},
				Annotations:     map[string]string{"c": "d"},
				OwnerReferences: []metav1.OwnerReference{owner},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "remediation"}}},
			Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
				ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"},
				Parameters:     map[string]string{"mode": "warm"}},
			Status: v1alpha1.RemediationRequestStatus{Conditions: conditions},
		}

		kept, err := remediationRequest(request)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.RemediationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0-reboot", UID: "request-uid", ResourceVersion: "9",
				OwnerReferences: []metav1.OwnerReference{owner}},
			Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
				ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"}},
			Status: v1alpha1.RemediationRequestStatus{Conditions: conditions},
		}))
	})

	It("keeps the owner references, the phase, the skipped nodes, the results and the conditions of a "+
		"ValidationRequest, and drops the others", func() {
		controller := true
		owner := metav1.OwnerReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Incident", Name: "node-a",
			UID: "incident-uid", Controller: &controller}
		at := metav1.Now()
		conditions := []metav1.Condition{{Type: "Complete", Status: metav1.ConditionTrue, Reason: "Done"}}
		request := &v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0", UID: "request-uid", ResourceVersion: "9",
				Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d"},
				OwnerReferences: []metav1.OwnerReference{owner},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "remediation"}}},
			Spec: v1alpha1.ValidationRequestSpec{Tests: []string{dcgmDiag},
				Targets: []v1alpha1.ValidationTarget{{Name: "node-a"}},
				Trigger: v1alpha1.ValidationTriggerRevalidation},
			Status: v1alpha1.ValidationRequestStatus{
				Phase: v1alpha1.ValidationPhaseFailed, StartTime: &at, CompletionTime: &at,
				TestGroups: []v1alpha1.TestGroupStatus{{}},
				Results: []v1alpha1.ValidationResult{{Target: "node-a", Test: dcgmDiag,
					Outcome: v1alpha1.ValidationOutcomeFailed, ErrorCode: "E1", Message: "diag failed",
					Metrics: map[string]string{"temperature": "90"}}},
				Skipped:    &v1alpha1.SkippedStatus{Nodes: []string{"node-b"}, Tests: []string{"nccl"}},
				Conditions: conditions,
			},
		}

		kept, err := remediationValidationRequest(request)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0", UID: "request-uid", ResourceVersion: "9",
				OwnerReferences: []metav1.OwnerReference{owner}},
			Status: v1alpha1.ValidationRequestStatus{
				Phase: v1alpha1.ValidationPhaseFailed,
				Results: []v1alpha1.ValidationResult{{Test: dcgmDiag, Outcome: v1alpha1.ValidationOutcomeFailed,
					ErrorCode: "E1", Message: "diag failed"}},
				Skipped:    &v1alpha1.SkippedStatus{Nodes: []string{"node-b"}},
				Conditions: conditions,
			},
		}))
	})
})
