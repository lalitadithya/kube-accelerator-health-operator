package kubeclient

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The specs apply to an Incident, as a stage applies its status and the apiserver applies the spec of a call.
var _ = Describe("ApplyStatus and ApplySpec", func() {
	It("fail on an object that is gone, and create none: the apply has the UID of the object", func(ctx SpecContext) {
		name := uniqueName("gone")
		incident := &incidentv1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: incidentv1alpha1.IncidentSpec{
				NodeMeta: &incidentv1alpha1.NodeMeta{Name: name, UID: types.UID(name + "-uid")},
			},
		}
		Expect(env.Client.Create(ctx, incident)).To(Succeed())
		Expect(env.Client.Delete(ctx, incident)).To(Succeed())

		gone := func() bool {
			return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), &incidentv1alpha1.Incident{}))
		}
		Eventually(gone).Should(BeTrue())

		status := &incidentv1alpha1.IncidentStatus{Quarantine: &incidentv1alpha1.QuarantineStatus{Rule: "gpu-failures"}}
		_, err := ApplyStatus(ctx, env.Client, incident, status, "quarantine", false)
		Expect(err).To(HaveOccurred())

		_, err = ApplySpec(ctx, env.Client, incident, &incident.Spec, "monitors/gpu-monitor", false)
		Expect(err).To(HaveOccurred())

		Expect(gone()).To(BeTrue(), "no apply creates the Incident again")
	})
})
