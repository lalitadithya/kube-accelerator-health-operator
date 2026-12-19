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

var _ = Describe("The cache of the stage", func() {
	// The other specs read the Incidents through the same transform, so a read of a field that the transform drops
	// fails them.
	It("keeps each field of an Incident that the stage reads, and drops the others", func() {
		full := testenv.FullIncident()

		kept, err := stage.TransformIncident(cachedIncident)(full.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.Incident{
			TypeMeta: full.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{Name: full.Name, UID: full.UID, ResourceVersion: full.ResourceVersion,
				Generation: full.Generation, CreationTimestamp: full.CreationTimestamp,
				DeletionTimestamp: full.DeletionTimestamp, Finalizers: []string{v1alpha1.QuarantineFinalizer},
				Annotations: tracing.OnlyAnnotation(full.Annotations)},
			Spec: v1alpha1.IncidentSpec{Incidents: full.Spec.Incidents},
			Status: v1alpha1.IncidentStatus{
				Conditions: full.Status.Conditions,
				Quarantine: full.Status.Quarantine,
			},
		}))
	})
})
