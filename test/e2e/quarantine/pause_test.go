//go:build e2e

package quarantine

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// pauseResponse sets spec.responsePaused of the Incident of the node, as a user does with kubectl patch.
func pauseResponse(ctx context.Context, nodeName string, paused bool) {
	GinkgoHelper()

	patch := client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"spec":{"responsePaused":%t}}`, paused))
	incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	Expect(f.Client.Patch(ctx, incident, patch)).To(Succeed())
}

// A user stops the response of the pipeline to the entries of a node with spec.responsePaused of its Incident.
var _ = Describe("A quarantine that the user pauses", Ordered, func() {
	var nodeName string

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, basicMatchPolicy())

		nodeName = f.SelectNode(ctx, framework.KWOK)
	})

	It("holds the quarantine of a paused Incident after the end of its failure, and lifts it when the user ends the pause",
		func(ctx SpecContext) {
			f.Report(ctx, framework.NewIncident(nodeName))
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			By("Step 1: the user pauses the response, and the end of the failure lifts no part of the quarantine")
			pauseResponse(ctx, nodeName, true)
			f.Report(ctx, framework.NewIncident(nodeName).Resolved())

			Eventually(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Spec.ResponsePaused).To(BeTrue())
				g.Expect(incidentv1alpha1.IncidentResolved(&incident.Spec)).To(BeTrue(), "the Incident records the end")
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Consistently(ctx, func(g Gomega) {
				expectQuarantined(ctx, g, nodeName)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("Step 2: the user ends the pause, and the stage lifts the quarantine")
			pauseResponse(ctx, nodeName, false)
			waitForRelease(ctx, nodeName)
		})
})
