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

var _ = Describe("The cache of the revalidation stage", func() {
	// The passes of the other specs read the Incidents and the requests through the same transforms. Thus a read of a
	// field that a transform drops fails them.
	// The stage reads the other stages only through the condition Remediated. Thus the cache drops the drain and the
	// remediation sections, as the sections of the other stages.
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
				Conditions:   full.Status.Conditions,
				Revalidation: full.Status.Revalidation,
			},
		}))
		Expect(full.Status.Drain).NotTo(BeNil(), "the full Incident has a drain section to drop")
		Expect(full.Status.Remediation).NotTo(BeNil(), "the full Incident has a remediation section to drop")
	})

	It("keeps the owner references, the phase, the skipped nodes, the results and the conditions of a "+
		"ValidationRequest, and drops the others", func() {
		controller := true
		owner := metav1.OwnerReference{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Incident", Name: "node-a",
			UID: "incident-uid", Controller: &controller}
		at := metav1.Now()
		conditions := []metav1.Condition{{Type: "Complete", Status: metav1.ConditionTrue, Reason: "Done"}}
		request := &v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a-a1", UID: "request-uid", ResourceVersion: "9",
				Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d"},
				OwnerReferences: []metav1.OwnerReference{owner},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "revalidation"}}},
			Spec: v1alpha1.ValidationRequestSpec{Tests: []string{dcgmDiag},
				Targets: []v1alpha1.ValidationTarget{{Name: "node-a"}}, Trigger: v1alpha1.ValidationTriggerRevalidation},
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

		kept, err := TransformRequest(request)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a-a1", UID: "request-uid", ResourceVersion: "9",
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
