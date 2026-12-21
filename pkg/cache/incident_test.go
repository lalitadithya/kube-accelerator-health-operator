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

// fullIncident returns an Incident with each field that the cache keeps, and fields that it drops.
func fullIncident() *v1alpha1.Incident {
	at := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))

	return &v1alpha1.Incident{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "uid-a", ResourceVersion: "7", Generation: 3,
			CreationTimestamp: at, DeletionTimestamp: &at,
			Finalizers:      []string{"example.com/hold", v1alpha1.NodeConditionsFinalizer},
			Labels:          map[string]string{"a": "b"},
			Annotations:     map[string]string{"c": "d", tracing.Annotation: traceparent},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Node", Name: "node-a"}},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "quarantine"}}},
		Spec: v1alpha1.IncidentSpec{NodeUID: "node-uid", Incidents: []v1alpha1.IncidentEntry{
			{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue, Message: "failed"}}},
		Status: v1alpha1.IncidentStatus{
			Conditions: []metav1.Condition{
				{Type: v1alpha1.ConditionQuarantined, Status: metav1.ConditionTrue, Reason: v1alpha1.ReasonSucceeded},
				{Type: v1alpha1.ConditionDrained, Status: metav1.ConditionFalse, Reason: v1alpha1.ReasonInProgress},
			},
			Quarantine:  &v1alpha1.QuarantineStatus{ObservedGeneration: 1},
			Drain:       &v1alpha1.DrainStatus{ObservedGeneration: 2},
			Remediation: &v1alpha1.RemediationStatus{ObservedGeneration: 3},
		},
	}
}

var _ = Describe("The Incident transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*v1alpha1.Incident) any) {
			incident := fullIncident()

			cached, err := incidentTransform(incident.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*v1alpha1.Incident))).To(Equal(field(incident)))
		},
		Entry("the identity, needed by quarantine, drainer, remediation, TTL and node conditions",
			func(i *v1alpha1.Incident) any { return []any{i.Name, i.UID, i.ResourceVersion} }),
		Entry("the generation, needed by quarantine, drainer, remediation and TTL",
			func(i *v1alpha1.Incident) any { return i.Generation }),
		Entry("the creation time, needed by drainer, TTL and the stage metrics",
			func(i *v1alpha1.Incident) any { return i.CreationTimestamp }),
		Entry("the deletion time, needed by quarantine, drainer, remediation, TTL and node conditions",
			func(i *v1alpha1.Incident) any { return i.DeletionTimestamp }),
		Entry("the trace context, needed by quarantine, drainer, remediation, TTL and node conditions",
			func(i *v1alpha1.Incident) any { return i.Annotations[tracing.Annotation] }),
		Entry("the failures, needed by quarantine, drainer, remediation, TTL and node conditions",
			func(i *v1alpha1.Incident) any { return i.Spec.Incidents }),
		Entry("the UID of the Node, needed by TTL", func(i *v1alpha1.Incident) any { return i.Spec.NodeUID }),
		Entry("the conditions, needed by quarantine, drainer, remediation and TTL",
			func(i *v1alpha1.Incident) any { return i.Status.Conditions }),
		Entry("the quarantine section, needed by quarantine", func(i *v1alpha1.Incident) any {
			return i.Status.Quarantine
		}),
		Entry("the drain section, needed by drainer", func(i *v1alpha1.Incident) any { return i.Status.Drain }),
		Entry("the remediation section, needed by remediation",
			func(i *v1alpha1.Incident) any { return i.Status.Remediation }),
	)

	It("keeps only the finalizer of the node condition controller, which needs it", func() {
		cached, err := incidentTransform(fullIncident())
		Expect(err).NotTo(HaveOccurred())
		Expect(cached.(*v1alpha1.Incident).Finalizers).To(Equal([]string{v1alpha1.NodeConditionsFinalizer}))

		Expect(ownFinalizer([]string{"a"}, "b")).To(BeNil())
		Expect(ownFinalizer(nil, "b")).To(BeNil())
	})

	It("drops the labels, the other annotations, the owner references and the managed fields", func() {
		cached, err := incidentTransform(fullIncident())
		Expect(err).NotTo(HaveOccurred())

		incident := cached.(*v1alpha1.Incident)
		Expect(incident.Labels).To(BeNil())
		Expect(incident.Annotations).To(Equal(map[string]string{tracing.Annotation: traceparent}))
		Expect(incident.OwnerReferences).To(BeNil())
		Expect(incident.ManagedFields).To(BeNil())
	})

	It("refuses an object that is not an Incident", func() {
		_, err := incidentTransform(&metav1.PartialObjectMetadata{})
		Expect(err).To(MatchError(ContainSubstring("expected an Incident")))
	})
})
