//go:build e2e

package preflight

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// A failed check reports the fault of its node with the token of its pod, and the pipeline moves the workload.
var _ = Describe("The report of a failed preflight check", func() {
	It("quarantines the node of the check and drains its pod, and the new pod of the workload runs on the other "+
		"worker, where its check passes", func(ctx SpecContext) {
		nodes := f.SelectNodes(ctx, framework.Real, 2)
		faulty, healthy := nodes[0], nodes[1]
		namespace := f.CreateNamespace(ctx, preflightPrefix)

		createCheckAccount(ctx, namespace)
		f.UsePolicies(ctx, preflightPolicy(reportCheck), faultPolicy(namespace), reportTest(healthCheckImage(ctx)))

		Eventually(ctx, func() ([]string, error) {
			return dryRunChecks(ctx, namespace)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal([]string{reportCheck}),
			"the kube-apiserver does not call the webhook for a pod of %s", namespace)

		setFault(ctx, faulty, faultIncident)
		DeferCleanup(func(ctx context.Context) { setFault(ctx, faulty, "") })

		By("Step 1: the check of the pod on the faulty node reports the fault of its node with the token of its pod")
		createWorkload(ctx, namespace, faulty, healthy)

		Eventually(ctx, func() (*v1alpha1.Impact, error) {
			return reportedImpact(ctx, faulty, namespace+"/"+checkAccount)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Entity", BeEmpty()), HaveField("Resolved", false)), "no check of a pod on the node %s "+
			"reported: the scheduler can put the first pod of the workload on %s, against its preference", faulty,
			healthy)

		By("Step 2: the pipeline quarantines the faulty node, and drains the pod of the workload")
		f.WaitForCondition(ctx, faulty, v1alpha1.ConditionQuarantined, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		f.WaitForCondition(ctx, faulty, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		By("Step 3: the one pod of the workload runs on the other worker, after its check passes")
		Eventually(ctx, func(g Gomega) {
			pods, err := workloadPods(ctx, namespace)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pods).To(ConsistOf(And(
				HaveField("Spec.NodeName", healthy),
				HaveField("Status.Phase", corev1.PodRunning),
				HaveField("Status.InitContainerStatuses", ConsistOf(And(HaveField("Name", reportCheck),
					HaveField("State.Terminated.ExitCode", BeZero())))),
			)))
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed(), "the workload does not "+
			"have exactly one pod, which runs on the node %s after its check passes", healthy)
	})
})
