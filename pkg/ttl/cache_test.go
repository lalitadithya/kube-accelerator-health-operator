package ttl

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

var _ = Describe("The cache of the TTL controller", func() {
	// The passes of the other specs read the Incidents and the Nodes through the same transforms. Thus a read of a
	// field that a transform drops fails them.
	It("keeps each field of an Incident that the controller reads, and drops the others", func() {
		full := testenv.FullIncident()

		kept, err := stage.TransformIncident(cachedIncident)(full.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.Incident{
			TypeMeta: full.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{Name: full.Name, UID: full.UID, ResourceVersion: full.ResourceVersion,
				Generation: full.Generation, CreationTimestamp: full.CreationTimestamp,
				DeletionTimestamp: full.DeletionTimestamp, Annotations: tracing.OnlyAnnotation(full.Annotations)},
			Spec: v1alpha1.IncidentSpec{NodeUID: full.Spec.NodeUID, Incidents: []v1alpha1.IncidentEntry{
				{Type: full.Spec.Incidents[0].Type, Status: full.Spec.Incidents[0].Status,
					LastTransitionTime: full.Spec.Incidents[0].LastTransitionTime},
				{Type: full.Spec.Incidents[1].Type, Status: full.Spec.Incidents[1].Status,
					LastTransitionTime: full.Spec.Incidents[1].LastTransitionTime}}},
			Status: v1alpha1.IncidentStatus{Conditions: full.Status.Conditions},
		}))
	})

	It("keeps the name, the UID and the resourceVersion of a Node", func() {
		objectMeta := metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "5",
			Labels: map[string]string{"a": "b"}, Annotations: map[string]string{"c": "d"},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}}
		identity := metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "5"}
		metadata := metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}

		kept, err := TransformNode(&metav1.PartialObjectMetadata{TypeMeta: metadata, ObjectMeta: objectMeta})
		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&metav1.PartialObjectMetadata{TypeMeta: metadata, ObjectMeta: identity}))

		kept, err = TransformNode(&corev1.Node{ObjectMeta: objectMeta, Spec: corev1.NodeSpec{Unschedulable: true}})
		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&corev1.Node{ObjectMeta: identity}))

		_, err = TransformNode(&corev1.Pod{})
		Expect(err).To(MatchError(ContainSubstring("expected a Node")))
	})
})
