package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

var _ = Describe("The cache of the remediation stage", func() {
	// The passes of the other specs read the Incidents and the requests through the same transforms. Thus a read of a
	// field that a transform drops fails them.
	// The stage reads the drain stage only through the condition Drained. Thus the cache drops the drain section, as
	// the sections of the other stages.
	It("keeps the spec, its own section and all the conditions, and drops the sections of the other stages", func() {
		full := testenv.FullIncident()

		kept, err := stage.TransformIncident(cachedIncident)(full.DeepCopy())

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
			ObjectMeta: metav1.ObjectMeta{Name: "node-a-a1", UID: "request-uid", ResourceVersion: "9",
				Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d"},
				OwnerReferences: []metav1.OwnerReference{owner},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "remediation"}}},
			Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
				ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"},
				Parameters:     map[string]string{"mode": "warm"}},
			Status: v1alpha1.RemediationRequestStatus{Conditions: conditions},
		}

		kept, err := TransformRequest(request)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.RemediationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a-a1", UID: "request-uid", ResourceVersion: "9",
				OwnerReferences: []metav1.OwnerReference{owner}},
			Spec: v1alpha1.RemediationRequestSpec{RecoveryAction: reboot,
				ImpactSelector: v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"}},
			Status: v1alpha1.RemediationRequestStatus{Conditions: conditions},
		}))
	})
})
