package nodeconditions

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

var _ = Describe("The cache of the controller", func() {
	// The passes of the other specs read the Incidents through the same transform, so a read of a field that the
	// transform drops fails them.
	It("keeps each field of an Incident that the controller reads, and drops the others", func() {
		full := testenv.FullIncident()
		device, node := full.Spec.Incidents[0], full.Spec.Incidents[1]

		kept, err := stage.TransformIncident(cachedIncident)(full.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&v1alpha1.Incident{
			TypeMeta: full.TypeMeta,
			ObjectMeta: metav1.ObjectMeta{Name: full.Name, UID: full.UID, ResourceVersion: full.ResourceVersion,
				Generation: full.Generation, DeletionTimestamp: full.DeletionTimestamp,
				Finalizers:  []string{v1alpha1.NodeConditionsFinalizer},
				Annotations: tracing.OnlyAnnotation(full.Annotations)},
			Spec: v1alpha1.IncidentSpec{Incidents: []v1alpha1.IncidentEntry{
				{Type: device.Type, Status: device.Status, Message: device.Message, Impact: []v1alpha1.Impact{{
					Selector: device.Impact[0].Selector, Reasons: device.Impact[0].Reasons,
					RecoveryLadder: []v1alpha1.RecoveryStep{{Action: device.Impact[0].RecoveryLadder[0].Action}},
				}}},
				{Type: node.Type, Status: node.Status, Message: node.Message, Impact: []v1alpha1.Impact{{
					Selector: node.Impact[0].Selector, Reasons: node.Impact[0].Reasons,
					RecoveryLadder: []v1alpha1.RecoveryStep{{Action: node.Impact[0].RecoveryLadder[0].Action}},
				}}},
			}},
			Status: v1alpha1.IncidentStatus{Conditions: full.Status.Conditions},
		}))
	})
})
