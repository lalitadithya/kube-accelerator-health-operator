package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// The recovery action and the validation test of the specs.
const (
	// reboot is the recovery action of the specs.
	reboot = "REBOOT"
	// dcgmDiag is the name of the validation test of the specs.
	dcgmDiag = "dcgm-diag-test"
)

// incidentOwner returns the reference of the Incident of node-a, as the controller of a request.
func incidentOwner() metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Incident", Name: "node-a",
		UID: "incident-uid", Controller: new(true)}
}

// fullRemediationRequest returns a RemediationRequest with fields that the cache keeps and fields that it drops.
func fullRemediationRequest() *v1alpha1.RemediationRequest {
	return &v1alpha1.RemediationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0-reboot", UID: "request-uid", ResourceVersion: "9",
			CreationTimestamp: metav1.Now(), Labels: map[string]string{"a": "b"},
			Annotations:     map[string]string{"c": "d"},
			OwnerReferences: []metav1.OwnerReference{incidentOwner()},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "remediation"}}},
		Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
			ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"},
			Parameters:     map[string]string{"mode": "warm"}},
		Status: v1alpha1.RemediationRequestStatus{Conditions: []metav1.Condition{
			{Type: v1alpha1.ConditionSucceeded, Status: metav1.ConditionTrue, Reason: "Rebooted"}}},
	}
}

// fullValidationRequest returns a ValidationRequest with a value in each field of its spec and its status.
func fullValidationRequest() *v1alpha1.ValidationRequest {
	at := metav1.Now()

	return &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0", UID: "request-uid", ResourceVersion: "9",
			Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d",
				tracing.Annotation: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"},
			OwnerReferences: []metav1.OwnerReference{incidentOwner()},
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
			Conditions: []metav1.Condition{{Type: "Complete", Status: metav1.ConditionTrue, Reason: "Done"}},
		},
	}
}

var _ = Describe("The RemediationRequest transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*v1alpha1.RemediationRequest) any) {
			request := fullRemediationRequest()

			cached, err := remediationRequestTransform(request.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*v1alpha1.RemediationRequest))).To(Equal(field(request)))
		},
		Entry("the identity, needed by remediation", func(r *v1alpha1.RemediationRequest) any {
			return []any{r.Name, r.Namespace, r.UID, r.ResourceVersion}
		}),
		Entry("the owner references, needed by remediation", func(r *v1alpha1.RemediationRequest) any {
			return r.OwnerReferences
		}),
		Entry("the entity and the action, needed by remediation", func(r *v1alpha1.RemediationRequest) any {
			return []any{r.Spec.ImpactSelector, r.Spec.RecoveryAction}
		}),
		Entry("the conditions, needed by remediation", func(r *v1alpha1.RemediationRequest) any {
			return r.Status.Conditions
		}),
	)

	It("drops the fields that no controller reads", func() {
		cached, err := remediationRequestTransform(fullRemediationRequest())
		Expect(err).NotTo(HaveOccurred())
		Expect(cached).To(Equal(&v1alpha1.RemediationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "1a2b3c4d-0-reboot", UID: "request-uid", ResourceVersion: "9",
				OwnerReferences: []metav1.OwnerReference{incidentOwner()}},
			Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
				ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"}},
			Status: v1alpha1.RemediationRequestStatus{Conditions: fullRemediationRequest().Status.Conditions},
		}))
	})
})

var _ = Describe("The ValidationRequest transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*v1alpha1.ValidationRequest) any) {
			request := fullValidationRequest()

			cached, err := validationRequestTransform(request.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*v1alpha1.ValidationRequest))).To(Equal(field(request)))
		},
		Entry("the identity, needed by lifecycle and remediation", func(r *v1alpha1.ValidationRequest) any {
			return []any{r.Name, r.Namespace, r.UID, r.ResourceVersion}
		}),
		Entry("the owner references, needed by remediation", func(r *v1alpha1.ValidationRequest) any {
			return r.OwnerReferences
		}),
		Entry("the trace context, needed by lifecycle and remediation", func(r *v1alpha1.ValidationRequest) any {
			return r.Annotations[tracing.Annotation]
		}),
		Entry("the spec, needed by lifecycle", func(r *v1alpha1.ValidationRequest) any { return r.Spec }),
		Entry("the status, needed by lifecycle and remediation", func(r *v1alpha1.ValidationRequest) any {
			return r.Status
		}),
	)

	It("drops the labels, the other annotations and the managed fields", func() {
		cached, err := validationRequestTransform(fullValidationRequest())
		Expect(err).NotTo(HaveOccurred())
		Expect(cached.(*v1alpha1.ValidationRequest).Labels).To(BeNil())
		Expect(cached.(*v1alpha1.ValidationRequest).Annotations).To(HaveLen(1))
		Expect(cached.(*v1alpha1.ValidationRequest).ManagedFields).To(BeNil())
	})
})
