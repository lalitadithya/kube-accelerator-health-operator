//go:build e2e

package preflight

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// A failed check reports the fault of its node to the socket of the node-agent, which relays it to the apiserver.
var _ = Describe("The report of a failed preflight check", func() {
	var faultyNodeName, healthyNodeName, namespace string

	BeforeEach(func(ctx SpecContext) {
		nodeNames := f.SelectNodes(ctx, framework.Real, 2)
		faultyNodeName, healthyNodeName = nodeNames[0], nodeNames[1]
		namespace = createPrivilegedNamespace(ctx, preflightPrefix)

		createCheckAccount(ctx, namespace)
		f.UsePolicies(ctx, preflightPolicy(reportCheck), faultPolicy(namespace), reportTest(healthCheckImage(ctx)))

		Eventually(ctx, func() ([]string, error) {
			return dryRunChecks(ctx, namespace)
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Equal([]string{reportCheck}), "the kube-apiserver does not call the webhook for a pod of %s", namespace)

		setFault(ctx, faultyNodeName, faultIncident)
		DeferCleanup(setFault, faultyNodeName, "")
	})

	It("reaches the apiserver through the node-agent with the status INFO by default, and the pipeline does not "+
		"act on the node",
		func(ctx SpecContext) {
			start := time.Now()

			By("Step 1: the check of the pod on the faulty node reports the fault, and the node-agent relays it as INFO")
			createWorkload(ctx, namespace, faultyNodeName, healthyNodeName)

			Eventually(ctx, func() ([]incidentv1alpha1.IncidentReport, error) {
				return relayedReports(ctx, faultyNodeName, start)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					And(
						Not(BeEmpty()),
						HaveEach(HaveField("Spec.Status", incidentv1alpha1.ReportStatusInfo)),
					),
					"no check of a pod on the node %s reported: the scheduler can put the first pod of the workload on %s, "+
						"against its preference",
					faultyNodeName,
					healthyNodeName,
				)

			By("Step 2: the pipeline does not act: the faulty node has no impact of the check, and no cordon")
			Consistently(ctx, func(g Gomega) {
				impact, err := reportedImpact(ctx, faultyNodeName, relayAgent)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(impact).To(BeNil())

				node, err := f.GetNode(ctx, faultyNodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeFalse())
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())
		})

	It("in the trusted mode quarantines the node of the check and drains its pod, and the new pod of the workload "+
		"runs on the other worker, where its check passes",
		func(ctx SpecContext) {
			By("Step 1: the operator binds the node-agent to reporter-incidents-all, and turns off the INFO override")
			trustChecks(ctx)

			By("Step 2: the check of the pod on the faulty node reports the fault, and the node-agent relays its status")
			createWorkload(ctx, namespace, faultyNodeName, healthyNodeName)

			Eventually(ctx, func() (*incidentv1alpha1.Impact, error) {
				return reportedImpact(ctx, faultyNodeName, relayAgent)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					And(
						Not(BeNil()),
						HaveField("Entity", BeEmpty()),
						HaveField("Resolved", false),
					),
					"no check of a pod on the node %s reported: the scheduler can put the first pod of the workload on %s, "+
						"against its preference",
					faultyNodeName,
					healthyNodeName,
				)

			By("Step 3: the pipeline quarantines the faulty node, and drains the pod of the workload")
			f.WaitForCondition(
				ctx,
				faultyNodeName,
				incidentv1alpha1.ConditionQuarantined,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			f.WaitForCondition(
				ctx,
				faultyNodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			By("Step 4: the one pod of the workload runs on the other worker, after its check passes")
			Eventually(ctx, func(g Gomega) {
				pods, err := workloadPods(ctx, namespace)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pods).To(ConsistOf(And(
					HaveField("Spec.NodeName", healthyNodeName),
					HaveField("Status.Phase", corev1.PodRunning),
					HaveField("Status.InitContainerStatuses", ConsistOf(And(
						HaveField("Name", reportCheck),
						HaveField("State.Terminated.ExitCode", BeZero()),
					))),
				)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(
					Succeed(),
					"the workload does not have exactly one pod, which runs on the node %s after its check passes",
					healthyNodeName,
				)
		})
})
