package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

var _ = Describe("The cache of the drainer", func() {
	// The passes of the other specs read the Incidents through the same transform, so a read of a field that the
	// transform drops fails them.
	It("keeps each field of an Incident that the drainer reads, and drops the others", func() {
		full := testenv.FullIncident()

		kept, err := stage.TransformIncident(cachedIncident)(full.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.Incident{
			TypeMeta: full.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{Name: full.Name, UID: full.UID, ResourceVersion: full.ResourceVersion,
				Generation: full.Generation, DeletionTimestamp: full.DeletionTimestamp},
			Spec: v1alpha1.IncidentSpec{Incidents: full.Spec.Incidents},
			Status: v1alpha1.IncidentStatus{
				Conditions: full.Status.Conditions,
				Drain:      full.Status.Drain,
				// A read of the section of another stage: the drainer applies the quarantine to a copy of the Node.
				Quarantine: full.Status.Quarantine,
			},
		}))
	})
})
