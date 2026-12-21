//go:build e2e

package incidents

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// cordonPolicy is a PipelinePolicy that cordons the node of a failure of the default reason, and turns each stage on.
func cordonPolicy() *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-ttl"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{
			Name:     "cordon",
			Priority: 100,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{
				Kind:       v1alpha1.RuleKindIncident,
				Expression: "incident.impact.exists(i, i.reason == '" + framework.DefaultReason + "')",
			}}},
			Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}},
			Drain: &v1alpha1.DrainSection{Enabled: true, Policies: []v1alpha1.PodPolicy{{
				Namespaces: []string{"e2e-ttl-*"}, Mode: v1alpha1.DrainModeEvict,
			}}},
			Remediation:  &v1alpha1.RemediationSection{Enabled: true},
			Revalidation: &v1alpha1.RevalidationSection{Enabled: true},
		}}},
	}
}

// pipelineControllers are the controllers that read cordonPolicy.
var pipelineControllers = []string{framework.Quarantine, framework.Drainer, framework.Remediation}

// quarantine reports a failure of the node, and waits until the quarantine holds the node. It returns the Incident.
func quarantine(ctx context.Context, node string) *v1alpha1.Incident {
	GinkgoHelper()

	f.Report(ctx, framework.NewIncident(node))
	f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())

	return incident
}

// waitForIncidentGone waits until the node has no Incident.
func waitForIncidentGone(ctx context.Context, node string) {
	GinkgoHelper()

	Expect(f.WaitForGone(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
}

// The TTL controller runs in the controller-manager, on the replica that leads.
var _ = Describe("The TTL controller", Ordered, func() {
	BeforeAll(func(ctx SpecContext) {
		DeferCleanup(func(ctx context.Context) {
			Expect(f.RestartControllers(ctx, pipelineControllers...)).To(Succeed())
		})
		f.UsePolicies(ctx, pipelineControllers, cordonPolicy())
	})

	It("writes the name and the UID of the Node in the Incident of the node", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)

		incident := quarantine(ctx, node)

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(incident.Spec.NodeMeta).To(Equal(&v1alpha1.NodeMeta{Name: node, UID: n.UID}))
	})

	It("deletes the Incident of a node that someone deletes, and the incident service writes no Incident for the node",
		func(ctx SpecContext) {
			node := f.SelectNode(ctx, framework.KWOK)
			quarantine(ctx, node)

			Expect(f.DeleteNode(ctx, node)).To(Succeed())
			waitForIncidentGone(ctx, node)

			err := f.TryReport(ctx, framework.NewIncident(node))
			Expect(status.Code(err)).To(Equal(codes.Unavailable), "error: %v", err)
			Expect(status.Convert(err).Message()).To(ContainSubstring("the Node does not exist"))

			_, err = f.GetIncident(ctx, node)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "error: %v", err)
		})

	It("deletes the Incident of a node that someone creates again with the same name", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		earlier := quarantine(ctx, node)

		DeferCleanup(func(ctx context.Context) {
			Expect(f.StartController(ctx, framework.TTL)).To(Succeed())
		})
		Expect(f.StopController(ctx, framework.TTL)).To(Succeed())

		Expect(f.DeleteNode(ctx, node)).To(Succeed())
		Expect(f.CreateKWOKNode(ctx, node, nil)).To(Succeed())
		Expect(f.WaitForNodeReady(ctx, node)).To(Succeed())

		replacement, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(earlier.Spec.NodeMeta).NotTo(BeNil())
		Expect(replacement.UID).NotTo(Equal(earlier.Spec.NodeMeta.UID))
		Expect(f.GetIncident(ctx, node)).To(HaveField("UID", earlier.UID), "no TTL controller deletes the Incident")

		Expect(f.StartController(ctx, framework.TTL)).To(Succeed())

		waitForIncidentGone(ctx, node)

		f.Report(ctx, framework.NewIncident(node))
		Expect(f.GetIncident(ctx, node)).To(HaveField("Spec.NodeMeta.UID", replacement.UID))
	})

	It("deletes the Incident of a node after the release of its quarantine", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		states := f.RecordStates(ctx, node)
		quarantine(ctx, node)

		request := framework.RemediationRequestName(node, framework.NodeSelector(node), framework.DefaultAction)
		f.WaitForRemediationRequest(ctx, request)
		Expect(f.CompleteRemediationRequest(ctx, request, true, "The node rebooted")).To(Succeed())
		Eventually(ctx, func() *metav1.Condition {
			return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
			HavePrefix("Step 2")), "the remediation waits for the failure to resolve")

		f.Report(ctx, framework.NewIncident(node).Resolved())

		released := states.WaitForDeletion(ctx)
		Expect(v1alpha1.IncidentResolved(&released.Spec)).To(BeTrue())
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionRemediated)).To(
			Equal(v1alpha1.ReasonSucceeded))
		Expect(v1alpha1.ConditionReason(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
			Equal(v1alpha1.ReasonUnquarantined))

		n, err := f.GetNode(ctx, node)
		Expect(err).NotTo(HaveOccurred())
		Expect(n.Spec.Unschedulable).To(BeFalse())
	})

	It("keeps the Incident of a node while a failure is open", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		incident := quarantine(ctx, node)

		Consistently(ctx, func() (*v1alpha1.Incident, error) {
			return f.GetIncident(ctx, node)
		}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(
			HaveField("UID", incident.UID))
	})
})
