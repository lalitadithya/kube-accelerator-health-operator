//go:build e2e

package pipeline

import (
	"context"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// expectCordonedByRule checks the cordon and the taint of basicMatchQuarantine on the node, and their plan.
func expectCordonedByRule(ctx context.Context, node string) {
	GinkgoHelper()

	waitForCordon(ctx, node, true)

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded)
	Expect(condition.Message).To(Equal("Quarantined"))

	quarantine := getIncident(ctx, node).Status.Quarantine
	Expect(quarantine).NotTo(BeNil())
	Expect(quarantine.Plan).To(And(HaveField("Operation", v1alpha1.QuarantineOperationQuarantine),
		HaveField("Cordon", Not(BeNil())), HaveField("Taints", ConsistOf(And(
			HaveField("Key", aggregatedNodeHealthTaint.Key), HaveField("Effect", aggregatedNodeHealthTaint.Effect))))))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).To(haveTaint(aggregatedNodeHealthTaint))
}

// expectDrainWaitsThenDeletePods checks that the drain waits for the pods, then deletes them and waits for the drain.
func expectDrainWaitsThenDeletePods(ctx context.Context, node, namespace string, pods []string) {
	GinkgoHelper()

	condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress)
	Expect(condition.Message).To(Equal("Draining the node"))

	f.ConsistentlyPodsExist(ctx, namespace, pods)
	Expect(conditionReason(ctx, node, v1alpha1.ConditionDrained)).To(Equal(v1alpha1.ReasonInProgress))
	waitForState(ctx, node, v1alpha1.NodeStateDraining)

	Expect(f.DeletePods(ctx, namespace, pods)).To(Succeed())
	f.WaitForPodsDeleted(ctx, namespace, pods)

	f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
}

// expectReleased checks that the node has no cordon and no taint, and that released records the release.
func expectReleased(ctx context.Context, node string, released *v1alpha1.Incident) {
	GinkgoHelper()

	waitForCordon(ctx, node, false)

	condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)
	Expect(condition).NotTo(BeNil(), "the Incident %s has no condition Quarantined", node)
	Expect(condition.Status).To(Equal(metav1.ConditionFalse))
	Expect(condition.Reason).To(Equal(v1alpha1.ReasonUnquarantined))
	Expect(condition.Message).To(Equal("Unquarantined"))
	Expect(condition.LastTransitionTime.IsZero()).To(BeFalse())
	Expect(released.Status.Quarantine.Plan).To(HaveField("Operation", v1alpha1.QuarantineOperationUnquarantine))

	n, err := f.GetNode(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
	Expect(n.Labels).NotTo(HaveKey(v1alpha1.NodeStateLabel))
}

// expectPipelineOrder checks that each value of the state label in seen is later in the pipeline: a short one can go.
func expectPipelineOrder(seen []string) {
	GinkgoHelper()

	order := []v1alpha1.NodeState{v1alpha1.NodeStateQuarantined, v1alpha1.NodeStateDraining,
		v1alpha1.NodeStateDrainSucceeded, v1alpha1.NodeStateLogCollecting, v1alpha1.NodeStateLogCollectionSucceeded,
		v1alpha1.NodeStateRemediating, v1alpha1.NodeStateRemediationSucceeded}
	last := -1

	for _, value := range seen {
		at := slices.Index(order, v1alpha1.NodeState(value))
		Expect(at).To(BeNumerically(">", last), "the state %q comes after the state before it in %v", value, seen)
		last = at
	}
}

// expectResolved checks that the incident service recorded the end of each failure of the Incident.
func expectResolved(g Gomega, incident *v1alpha1.Incident) {
	g.Expect(incident).NotTo(BeNil(), "no Incident")
	g.Expect(incident.Spec.Incidents).To(ContainElement(HaveField("Impact", Not(BeEmpty()))), "no failure")
	g.Expect(v1alpha1.IncidentResolved(&incident.Spec)).To(BeTrue(), "the failures of the node %s are open",
		incident.Name)
}

// The second failure comes after the release of the first, as NVSentinel runs its two tests in turn on one node.
// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent
// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent
var _ = Describe("Two fatal failures of a GPU of a real node, the second after the release of the first", Ordered,
	func() {
		var (
			node       string
			namespace  string
			pods       []string
			states     *framework.StateRecorder
			validation string
			released   *v1alpha1.Incident
		)

		BeforeAll(func(ctx SpecContext) {
			f.UsePolicies(ctx, smokePolicies()...)

			node = f.SelectNode(ctx, framework.Real)

			namespace = f.CreateNamespace(ctx, allowCompletionPrefix)
			pods = f.CreateGPUPods(ctx, namespace, node, gpusPerNode)
			f.WaitForPodsRunning(ctx, namespace, pods)

			states = f.RecordStates(ctx, node)
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can start node label watcher
		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can send fatal health event
		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node is cordoned
		It("cordons and taints the node for the failure of a GPU that a reboot of the node recovers",
			func(ctx SpecContext) {
				Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", node)

				f.Report(ctx, gpuFailure(node, gpu0, reboot))
				expectCordonedByRule(ctx, node)

				Expect(getIncident(ctx, node).Spec.Incidents).To(onlyNodeFailure(node,
					nodeImpact(framework.DefaultReason, false)))
			})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Drain label is set and pods are not evicted, delete the pod to move the process forward
		It("waits for the GPU pods to complete, and drains the node after their end", func(ctx SpecContext) {
			expectDrainWaitsThenDeletePods(ctx, node, namespace, pods)
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: RebootNode CR is created and completes
		// NVSentinel: tests/fault_management_test.go: TestPartialRecoveryClearsStaleRemediationFailed: supported failure on GPU0 remediates
		It("requests the reboot of the node, and waits after its success", func(ctx SpecContext) {
			name := framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)
			request := f.WaitForRemediationRequest(ctx, name)
			Expect(request.Spec.RecoveryAction).To(Equal(reboot))
			Expect(request.Spec.ImpactSelector).To(Equal(framework.NodeSelector(node)))

			incident := getIncident(ctx, node)
			Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

			f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonInProgress)
			waitForState(ctx, node, v1alpha1.NodeStateRemediating)
			Expect(f.CompleteRemediationRequest(ctx, name, true, "The node rebooted")).To(Succeed())

			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, node, v1alpha1.ConditionRemediated)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(HaveField("Message",
				HavePrefix("CoolOff:")), "the remediation waits for the failure to resolve")
			Expect(getIncident(ctx, node).Status.Remediation).To(HaveField("Plan", Not(BeNil())))
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Can send healthy event
		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node condition becomes healthy
		It("records the end of the failure in the Incident", func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu0, reboot).Resolved())

			Eventually(ctx, func(g Gomega) {
				expectResolved(g, states.Last())
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: ValidationRequest is created for the node
		It("creates the ValidationRequest of the node with the test of the reboot", func(ctx SpecContext) {
			var requests []v1alpha1.ValidationRequest

			Eventually(ctx, func() ([]v1alpha1.ValidationRequest, error) {
				var err error
				requests, err = f.ValidationRequestsOfNode(ctx, node)

				return requests, err
			}).WithTimeout(framework.Timeout).WithPolling(100 * time.Millisecond).Should(HaveLen(1))

			request := requests[0]
			validation = request.Name
			Expect(request.Spec.Tests).To(Equal([]string{dcgmDiagTest}))
			Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerRevalidation))
			Expect(metav1.IsControlledBy(&request, states.Last())).To(BeTrue())

			Eventually(ctx, func() *v1alpha1.RemediationStatus {
				return states.Last().Status.Remediation
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
				HaveField("Plan.Tests", Equal([]string{dcgmDiagTest}))))
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
		It("passes the test on the node", func(ctx SpecContext) {
			released = states.WaitForDeletion(ctx)

			condition := meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionRemediated)
			Expect(condition).To(And(Not(BeNil()), HaveField("Status", metav1.ConditionTrue),
				HaveField("Reason", v1alpha1.ReasonSucceeded)))
			Expect(validation).NotTo(BeEmpty())
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Node is uncordoned
		It("releases the node after the test", func(ctx SpecContext) {
			expectReleased(ctx, node, released)
		})

		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: Observed NVSentinel expected state label changes
		// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Observed NVSentinel expected state label changes
		It("sets the state label of the node in the order of the pipeline, and removes it after the release",
			func(ctx SpecContext) {
				Eventually(ctx, func(g Gomega) {
					seen := states.States()
					g.Expect(seen).NotTo(BeEmpty())
					g.Expect(seen[len(seen)-1]).To(BeEmpty(), "the release removes the label: %v", seen)
				}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

				seen := states.States()
				expectPipelineOrder(seen[:len(seen)-1])
			})

		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Can send fatal health event
		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Node is cordoned
		// NVSentinel: tests/fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated
		// NVSentinel: tests/fault_remediation_test.go: TestNewCRsAreCreatedAfterFaultsAreRemediated: new CR should be created on the same node after success
		It("quarantines the node again with a new Incident for a later failure that only the support can recover, "+
			"and evicts a pod that started after the release", func(ctx SpecContext) {
			By("the garbage collector deletes the requests of the released Incident")
			Expect(f.WaitForGone(ctx, &v1alpha1.RemediationRequest{ObjectMeta: metav1.ObjectMeta{
				Name: framework.RemediationRequestName(node, framework.NodeSelector(node), reboot)}})).To(Succeed())
			Expect(f.WaitForGone(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: validation}})).
				To(Succeed())

			By("a pod starts on the node after the release, and a later failure quarantines the node again")
			later := f.CreateNamespace(ctx, immediatePrefix)
			laterPods := f.CreatePods(ctx, later, node, 1, framework.PodOptions{})
			f.WaitForPodsRunning(ctx, later, laterPods)

			f.Report(ctx, gpuFailure(node, gpu1, contactSupport))
			expectCordonedByRule(ctx, node)
			Expect(getIncident(ctx, node).UID).NotTo(Equal(released.UID))

			By("the drain evicts the pod that started after the release")
			f.WaitForPodsDeleted(ctx, later, laterPods)
		})

		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Remediation failed label is set
		It("fails the remediation when the remediation plugin refuses the action", func(ctx SpecContext) {
			name := framework.RemediationRequestName(node, framework.NodeSelector(node), contactSupport)
			request := f.WaitForRemediationRequest(ctx, name)
			Expect(request.Spec.RecoveryAction).To(Equal(contactSupport))
			Expect(metav1.IsControlledBy(request, getIncident(ctx, node))).To(BeTrue())

			Expect(f.SetRemediationRequestConditions(ctx, name, metav1.Condition{
				Type: v1alpha1.ConditionAccepted, Status: metav1.ConditionFalse, Reason: "Unsupported",
				Message: "No remediation plugin performs " + contactSupport,
			})).To(Succeed())

			condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse,
				v1alpha1.ReasonFailed)
			Expect(condition.Message).To(Equal("The RemediationRequest " + name + " was refused: No remediation " +
				"plugin performs " + contactSupport))
			waitForState(ctx, node, v1alpha1.NodeStateRemediationFailed)
		})

		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Can send healthy event
		// NVSentinel: tests/smoke_test.go: TestFatalUnsupportedHealthEvent: Node is uncordoned
		It("holds the node with no test after the end of the failure, until an operator releases it and deletes the "+
			"Incident", func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu1, contactSupport).Resolved())

			f.WaitForCondition(ctx, node, v1alpha1.ConditionRemediated, metav1.ConditionFalse, v1alpha1.ReasonFailed)
			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, node, v1alpha1.ConditionQuarantined)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
				HaveField("Status", metav1.ConditionTrue), HaveField("Reason", v1alpha1.ReasonSucceeded),
				HaveField("Message", "Holding the node: the remediation failed")))
			Expect(f.ValidationRequestsOfNode(ctx, node)).To(BeEmpty())
			waitForCordon(ctx, node, true)
			waitForState(ctx, node, v1alpha1.NodeStateRemediationFailed)

			Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
				n.Spec.Unschedulable = false
				n.Spec.Taints = slices.DeleteFunc(n.Spec.Taints, func(taint corev1.Taint) bool {
					return taint.Key == aggregatedNodeHealthTaint.Key
				})
			})).To(Succeed())
			Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())

			deleted := states.WaitForDeletion(ctx)
			expectResolved(Default, deleted)
			Expect(v1alpha1.ConditionReason(deleted.Status.Conditions, v1alpha1.ConditionRemediated)).To(
				Equal(v1alpha1.ReasonFailed))

			n, err := f.GetNode(ctx, node)
			Expect(err).NotTo(HaveOccurred())
			Expect(n.Labels).NotTo(HaveKey(v1alpha1.NodeStateLabel), "the delete of the Incident removes the label")

			Consistently(ctx, func(g Gomega) {
				n, err := f.GetNode(ctx, node)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(n.Spec.Unschedulable).To(BeFalse(), "the hold applies nothing again")
				g.Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", aggregatedNodeHealthTaint.Key)))
			}).WithTimeout(framework.NeverTimeout).WithPolling(framework.Interval).Should(Succeed())
		})
	})
