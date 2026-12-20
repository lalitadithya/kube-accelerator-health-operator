package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// traceparent is a W3C trace context of a sampled span.
const traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"

var _ = Describe("The common part of an Incident that each view keeps", func() {
	It("keeps the identity, the generation, the deletion time, the trace context and all the conditions, and "+
		"nothing else", func() {
		deleted := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))
		conditions := []metav1.Condition{
			{Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded},
			{Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress},
		}
		incident := &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
				DeletionTimestamp: &deleted, CreationTimestamp: deleted, Finalizers: []string{"a", "b"},
				Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d",
					tracing.Annotation: traceparent},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "quarantine"}}},
			Spec: v1alpha1.IncidentSpec{NodeUID: "node-uid", Incidents: []v1alpha1.IncidentEntry{
				{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue}}},
			Status: v1alpha1.IncidentStatus{Conditions: conditions,
				Quarantine: &v1alpha1.QuarantineStatus{ObservedGeneration: 1}},
		}

		Expect(Incident(incident)).To(Equal(&v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
				DeletionTimestamp: &deleted, Annotations: map[string]string{tracing.Annotation: traceparent}},
			Status: v1alpha1.IncidentStatus{Conditions: conditions},
		}))
	})

	It("keeps only the finalizer of the controller", func() {
		Expect(ownFinalizer([]string{"a", "b"}, "b")).To(Equal([]string{"b"}))
		Expect(ownFinalizer([]string{"a"}, "b")).To(BeNil())
		Expect(ownFinalizer(nil, "b")).To(BeNil())
	})

	It("refuses an object that is not an Incident", func() {
		_, err := transformIncident(Incident)(&metav1.PartialObjectMetadata{})
		Expect(err).To(MatchError(ContainSubstring("expected an Incident")))
	})
})
