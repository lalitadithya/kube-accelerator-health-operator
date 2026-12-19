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

var _ = Describe("The cache of the drainer", func() {
	// The passes of the other specs read the Incidents through the same transform, so a read of a field that the
	// transform drops fails them.
	// The drainer reads the quarantine stage only through the condition Quarantined, so the cache drops the
	// quarantine section, as the sections of the other stages.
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
				Conditions: full.Status.Conditions,
				Drain:      full.Status.Drain,
			},
		}))
		Expect(full.Status.Quarantine).NotTo(BeNil(), "the full Incident has a quarantine section to drop")
	})
})
