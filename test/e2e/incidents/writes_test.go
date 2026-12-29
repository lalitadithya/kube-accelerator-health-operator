//go:build e2e

package incidents

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// A user changes only spec.responsePaused: the webhook of the custom resources, or the API of the database, checks it.
var _ = Describe("The writes of the spec of an Incident by a user", func() {
	It("refuses a change of an impact and a create of an Incident", func(ctx SpecContext) {
		nodeName := f.SelectNode(ctx, framework.KWOK)

		By("Step 1: the incident service creates the Incident of a failure of the node")

		f.Report(ctx, framework.NewIncident(nodeName))

		Eventually(ctx, func() error {
			_, err := f.GetIncident(ctx, nodeName)

			return err
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		By("Step 2: the user cannot resolve the impact of the agent; a controller write in between is a conflict, so the step reads again")

		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())

			resolved := incident.DeepCopy()
			for _, entry := range resolved.Spec.Incidents {
				for i := range entry.Impact {
					entry.Impact[i].Resolved = true
				}
			}

			err = f.Client.Update(ctx, resolved)
			g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			g.Expect(err).To(MatchError(ContainSubstring("a user changes only responsePaused")))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		By("Step 3: the user cannot create an Incident")

		userIncident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName + "-user"}}
		err := f.Client.Create(ctx, userIncident, client.DryRunAll)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring("only the API server creates an Incident")))
	})
})
