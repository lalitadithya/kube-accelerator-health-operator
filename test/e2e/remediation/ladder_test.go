//go:build e2e

package remediation

import (
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The impacts of the ladder specs: a GPU of a KWOK node, which only the incidents name.
const (
	// ladderReason is the reason of the GPU impacts whose ladders have a second step.
	ladderReason = "GpuNvlinkError"
	// ladderGPU is the GPU of the impacts.
	ladderGPU = "gpu-e2e-ladder"
	// contactSupport is the second device action of a ladder: a person repairs the GPU.
	contactSupport = "CONTACT_SUPPORT"
)

var _ = Describe("A recovery ladder with a second device action", Ordered, func() {
	var (
		nodeName    string
		gpuSelector incidentv1alpha1.EntitySelector
		gpuIncident *framework.IncidentBuilder
		states      *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.KWOK)
		gpuSelector = framework.DeviceSelector(framework.GPU, ladderGPU)
		gpuIncident = framework.NewIncident(nodeName).
			WithDevice(framework.GPU, ladderGPU).
			WithReason(ladderReason).
			WithLadder(
				framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_DEVICE, contactSupport),
			)
		states = f.RecordStates(ctx, nodeName)
	})

	It("asks for the second device action when the reset of the GPU fails", func(ctx SpecContext) {
		f.Report(ctx, gpuIncident)
		waitForQuarantine(ctx, nodeName)

		resetRemediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)
		f.WaitForRemediationRequest(ctx, resetRemediationRequestName)
		Expect(f.CompleteRemediationRequest(ctx, resetRemediationRequestName, false, "The reset failed")).To(Succeed())

		supportRemediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, contactSupport)
		remediationRequest := f.WaitForRemediationRequest(ctx, supportRemediationRequestName)
		Expect(remediationRequest.Spec.ImpactSelector).To(Equal(gpuSelector))
		Expect(remediationRequest.Spec.RecoveryAction).To(Equal(contactSupport))
		f.WaitForCondition(
			ctx,
			nodeName,
			incidentv1alpha1.ConditionRemediated,
			metav1.ConditionFalse,
			incidentv1alpha1.ReasonInProgress,
		)
	})

	It("releases the node after the second action and the end of the failure", func(ctx SpecContext) {
		supportRemediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, contactSupport)
		Expect(f.CompleteRemediationRequest(
			ctx,
			supportRemediationRequestName,
			true,
			"The support repaired the GPU",
		)).To(Succeed())
		f.Report(ctx, gpuIncident.Resolved())

		released := waitForRelease(ctx, nodeName, states)
		remediatedReason := incidentv1alpha1.ConditionReason(released.Status.Conditions, incidentv1alpha1.ConditionRemediated)
		Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
	})
})

var _ = Describe("A recovery ladder whose next step reboots the node", Ordered, func() {
	var (
		nodeName, rebootRemediationRequestName string
		gpuSelector                            incidentv1alpha1.EntitySelector
		gpuIncident                            *framework.IncidentBuilder
		states                                 *framework.StateRecorder
		copiedImpact                           incidentv1alpha1.Impact
	)

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.KWOK)
		gpuSelector = framework.DeviceSelector(framework.GPU, ladderGPU)
		rebootRemediationRequestName = framework.RemediationRequestName(
			nodeName,
			framework.NodeSelector(nodeName),
			framework.DefaultAction,
		)
		gpuIncident = framework.NewIncident(nodeName).
			WithDevice(framework.GPU, ladderGPU).
			WithReason(ladderReason).
			WithLadder(
				framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction),
			)
		states = f.RecordStates(ctx, nodeName)
		copiedImpact = incidentv1alpha1.Impact{
			Entity: incidentv1alpha1.EntityOf(gpuSelector),
			Reason: ladderReason,
			Agent:  framework.Namespace + "/" + framework.ServiceAccountOf(framework.Incident),
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{
				Scope:  incidentv1alpha1.ScopeNode,
				Action: framework.DefaultAction,
			}},
		}
	})

	It("copies the impact of the GPU to the NodeFailed entry when the reset of the GPU fails", func(ctx SpecContext) {
		f.Report(ctx, gpuIncident)
		waitForQuarantine(ctx, nodeName)

		resetRemediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)
		f.WaitForRemediationRequest(ctx, resetRemediationRequestName)
		Expect(f.CompleteRemediationRequest(ctx, resetRemediationRequestName, false, "The reset failed")).To(Succeed())

		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Remediation).NotTo(BeNil())
			g.Expect(incident.Status.Remediation.Requests).To(ConsistOf(incidentv1alpha1.StageRequest{
				Type:         incidentv1alpha1.StageRequestEscalation,
				IncidentType: incidentv1alpha1.IncidentTypeDeviceFailed,
				Agent:        framework.Agent,
				Entity:       incidentv1alpha1.EntityOf(gpuSelector),
				Reason:       ladderReason,
			}))
			g.Expect(incident.Spec.Incidents).To(ContainElement(And(
				HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", ConsistOf(copiedImpact)),
			)))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())
	})

	It("drains the whole node, and asks for the reboot of the node", func(ctx SpecContext) {
		Eventually(ctx, func(g Gomega) {
			incident, err := f.GetIncident(ctx, nodeName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(incident.Status.Drain).To(And(
				Not(BeNil()),
				HaveField("Plan", And(
					Not(BeNil()),
					HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
					HaveField("Devices", BeEmpty()),
				)),
			))

			drained := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionDrained)
			g.Expect(drained).To(And(
				Not(BeNil()),
				HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
				HaveField("ObservedGeneration", incident.Status.Drain.ObservedGeneration),
			))
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(Succeed())

		remediationRequest := f.WaitForRemediationRequest(ctx, rebootRemediationRequestName)
		Expect(remediationRequest.Spec.ImpactSelector).To(Equal(framework.NodeSelector(nodeName)))
		Expect(remediationRequest.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
	})

	It("resolves the copy after the reboot and the end of the failure of the GPU, and releases the node",
		func(ctx SpecContext) {
			Expect(f.CompleteRemediationRequest(ctx, rebootRemediationRequestName, true, "The node rebooted")).To(Succeed())
			f.Report(ctx, gpuIncident.Resolved())

			released := waitForRelease(ctx, nodeName, states)
			remediatedReason := incidentv1alpha1.ConditionReason(
				released.Status.Conditions,
				incidentv1alpha1.ConditionRemediated,
			)
			Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))

			copiedImpact.Resolved = true
			Expect(released.Spec.Incidents).To(ContainElement(And(
				HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", ConsistOf(copiedImpact)),
			)))
		})
})

var _ = Describe("A failed test of a GPU whose next recovery step reboots the node", Ordered, func() {
	var (
		nodeName                     string
		resetRemediationRequestName  string
		rebootRemediationRequestName string
		gpuSelector                  incidentv1alpha1.EntitySelector
		gpuIncident                  *framework.IncidentBuilder
		states                       *framework.StateRecorder
	)

	BeforeAll(func(ctx SpecContext) {
		nodeName = f.SelectNode(ctx, framework.KWOK)
		gpuSelector = framework.DeviceSelector(framework.GPU, ladderGPU)
		resetRemediationRequestName = framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)
		rebootRemediationRequestName = framework.RemediationRequestName(
			nodeName,
			framework.NodeSelector(nodeName),
			framework.DefaultAction,
		)
		gpuIncident = framework.NewIncident(nodeName).
			WithDevice(framework.GPU, ladderGPU).
			WithReason(gpuTestReason).
			WithLadder(
				framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
				framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction),
			)
		states = f.RecordStates(ctx, nodeName)
	})

	It("tests the GPU on its node after the reset of the GPU and the end of the failure", func(ctx SpecContext) {
		f.Report(ctx, gpuIncident)
		waitForQuarantine(ctx, nodeName)

		f.WaitForRemediationRequest(ctx, resetRemediationRequestName)
		Expect(f.CompleteRemediationRequest(ctx, resetRemediationRequestName, true, "The GPU reset")).To(Succeed())
		f.Report(ctx, gpuIncident.Resolved())

		var validationRequests []incidentv1alpha1.ValidationRequest

		Eventually(ctx, func() ([]incidentv1alpha1.ValidationRequest, error) {
			var err error

			validationRequests, err = f.ValidationRequestsOfNode(ctx, nodeName)

			return validationRequests, err
		}).
			WithTimeout(framework.Timeout).
			WithPolling(framework.Interval).
			Should(HaveLen(1))

		Expect(validationRequests[0].Name).To(Equal(resetRemediationRequestName))
		Expect(validationRequests[0].Spec.Tests).To(Equal([]string{gpuTest}))
	})

	It("fails the remediation when the test of the GPU fails, and holds the node with no reboot",
		func(ctx SpecContext) {
			endGPURun(ctx, resetRemediationRequestName, 251)

			condition := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonFailed,
			)
			Expect(condition.Message).To(Equal("The ValidationRequest " + resetRemediationRequestName + " failed: " +
				gpuTest + " Failed: the status does not match passIf"))

			Eventually(ctx, func() *metav1.Condition {
				return f.Condition(ctx, nodeName, incidentv1alpha1.ConditionQuarantined)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(And(
					Not(BeNil()),
					HaveField("Status", metav1.ConditionTrue),
					HaveField("Reason", incidentv1alpha1.ReasonSucceeded),
					HaveField("Message", "Holding the node: the remediation failed"),
				))

			Consistently(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Status.Remediation).NotTo(BeNil())
				g.Expect(incident.Status.Remediation.Requests).To(BeEmpty(), "no escalation of the resolved impact")

				remediationRequests, err := f.RemediationRequestsOfIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(remediationRequests).To(
					ConsistOf(HaveField("Name", resetRemediationRequestName)),
					"no RemediationRequest %s of the reboot",
					rebootRemediationRequestName,
				)

				node, err := f.GetNode(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s is not cordoned", nodeName)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())
		})

	It("releases the node when an operator deletes the Incident and then removes the marks of its plan",
		func(ctx SpecContext) {
			held, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(held.Status.Quarantine).NotTo(BeNil())
			plan := held.Status.Quarantine.Plan.DeepCopy()
			Expect(plan).NotTo(BeNil())

			incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
			Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())

			deleted := states.WaitForDeletion(ctx)
			remediatedReason := incidentv1alpha1.ConditionReason(
				deleted.Status.Conditions,
				incidentv1alpha1.ConditionRemediated,
			)
			Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonFailed))

			Expect(f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
				for _, taint := range plan.Taints {
					node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(onNode corev1.Taint) bool {
						return onNode.Key == taint.Key && onNode.Effect == taint.Effect
					})
				}

				for _, label := range plan.Labels {
					delete(node.Labels, label.Key)
				}

				if plan.Cordon != nil {
					node.Spec.Unschedulable = false
				}
			})).To(Succeed())

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
		})
})
