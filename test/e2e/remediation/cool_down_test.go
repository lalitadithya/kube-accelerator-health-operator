//go:build e2e

package remediation

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The e2e values of the Tiltfile set the cool-down of the CoolOff step to one minute.
var _ = Describe("A failure that stays open after its repair", Ordered, func() {
	var node, request string

	BeforeAll(func(ctx SpecContext) {
		node = f.SelectNode(ctx, framework.KWOK)
		request = framework.RemediationRequestName(node, framework.NodeSelector(node), framework.DefaultAction)
	})

	It("fails the remediation at the end of the cool-down, and creates no ValidationRequest", func(ctx SpecContext) {
		f.Report(ctx, framework.NewIncident(node))
		waitForQuarantine(ctx, node)

		f.WaitForRemediationRequest(ctx, request)
		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())

		condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
			v1alpha1.ReasonFailed)
		Expect(condition.Message).To(MatchRegexp(`^The failure of Node %s stayed open for the cool-down of \S+ `+
			`after the RemediationRequest %s$`, node, request))
		Expect(f.ValidationRequestsOfNode(ctx, node)).To(BeEmpty())
	})
})
