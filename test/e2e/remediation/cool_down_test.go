//go:build e2e

package remediation

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The e2e values of the Tiltfile set the cool-down of the CoolOff step to one minute.
var _ = Describe("A failure that stays open after its repair", Ordered, func() {
	var nodeName, remediationRequestName string

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.KWOK)
		remediationRequestName = framework.RemediationRequestName(
			nodeName,
			framework.NodeSelector(nodeName),
			framework.DefaultAction,
		)
	})

	It("fails the remediation at the end of the cool-down, and creates no ValidationRequest", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(nodeName))
		waitForQuarantine(ctx, nodeName)

		f.WaitForRemediationRequest(ctx, remediationRequestName)
		Expect(f.CompleteRemediationRequest(ctx, remediationRequestName, true, "The node rebooted")).To(Succeed())

		condition := f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonFailed,
		)
		Expect(condition.Message).To(MatchRegexp(
			`^The impacts of Node %s stayed open for the cool-down of \S+ `+
				`after the RemediationRequest %s$`,
			nodeName,
			remediationRequestName,
		))
		Expect(f.ValidationRequestsOfNode(ctx, nodeName)).To(BeEmpty())
	})
})
