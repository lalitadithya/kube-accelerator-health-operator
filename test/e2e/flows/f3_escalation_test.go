//go:build e2e

package flows

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The failure of the flow F3: a GPU of a KWOK node, which only the incidents name.
const (
	// f3Reason is the reason of the failure of the GPU, whose ladder has two device actions, then a reboot of the node.
	f3Reason = "F3GpuNvlinkError"
	// f3GPU is the ID of the failed GPU.
	f3GPU = "gpu-e2e-f3"
	// f3ContactSupport is the second device action of the ladder: a person repairs the GPU.
	f3ContactSupport = "CONTACT_SUPPORT"
)

// f3Policies returns the policy of the flow: one rule quarantines, drains and remediates the failures of the flow.
func f3Policies() []client.Object {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f3"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       "f3-gpu",
				Match:      flowMatch("f3", f3Reason),
				Quarantine: cordonAndTaint(),
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{flowNamespacePrefix("f3") + "*"},
						Mode:       incidentv1alpha1.DrainModeEvict,
					}},
				},
				Remediation:  &incidentv1alpha1.RemediationPolicy{Enabled: true},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{Enabled: true},
			}},
		},
	}

	return []client.Object{policy}
}

// Flow F3 escalates a failed GPU to its node: two device actions fail, and a reboot of the node repairs the GPU.
var _ = Describe("Flow F3: an escalation", func() {
	It("escalates a GPU to its node after two failed device actions, drains and reboots the node, and releases it",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f3", framework.KWOK, 1)[0]
			incidentRef := f.IncidentRef(nodeName)
			gpuSelector := framework.DeviceSelector(framework.GPU, f3GPU)
			nodeSelector := framework.NodeSelector(nodeName)
			resetName := framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)
			supportName := framework.RemediationRequestName(nodeName, gpuSelector, f3ContactSupport)
			rebootName := framework.RemediationRequestName(nodeName, nodeSelector, framework.DefaultAction)
			gpuIncident := framework.NewIncident(nodeName).
				WithDevice(framework.GPU, f3GPU).
				WithReason(f3Reason).
				WithLadder(
					framework.Step(incidentv1.ScopeType_DEVICE, framework.ComponentReset),
					framework.Step(incidentv1.ScopeType_DEVICE, f3ContactSupport),
					framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction),
				)
			copiedImpact := incidentv1alpha1.Impact{
				Entity:   incidentv1alpha1.EntityOf(gpuSelector),
				Reason:   f3Reason,
				Agent:    sharedtypes.ReleaseNamespace + "/" + framework.ServiceAccountOf(sharedtypes.IncidentController),
				Revision: 1,
				RecoveryLadder: []incidentv1alpha1.RecoveryStep{{
					Scope:  incidentv1alpha1.ScopeNode,
					Action: framework.DefaultAction,
				}},
			}
			states := f.RecordStates(ctx, nodeName)

			By("the failure of the GPU quarantines the node")
			f.Report(ctx, gpuIncident)
			waitForQuarantine(ctx, nodeName)

			By("the reset of the GPU fails, and the remediation asks for the second device action")

			resetRequest := f.WaitForRemediationRequest(ctx, resetName)
			Expect(resetRequest.Spec.IncidentRef).To(Equal(incidentRef))
			Expect(f.CompleteRemediationRequest(ctx, resetName, false, "The reset failed")).To(Succeed())

			supportRequest := f.WaitForRemediationRequest(ctx, supportName)
			Expect(supportRequest.Spec.ImpactSelector).To(Equal(gpuSelector))
			Expect(supportRequest.Spec.RecoveryAction).To(Equal(f3ContactSupport))
			Expect(supportRequest.Spec.IncidentRef).To(Equal(incidentRef))
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			By("the second device action fails, and the incident controller copies the impact of the GPU to the node")
			Expect(f.CompleteRemediationRequest(ctx, supportName, false, "The support did not repair the GPU")).
				To(Succeed())

			Eventually(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(incident.Status.Remediation).NotTo(BeNil())
				g.Expect(incident.Status.Remediation.Requests).To(ConsistOf(incidentv1alpha1.StageRequest{
					Type:         incidentv1alpha1.StageRequestEscalation,
					IncidentType: incidentv1alpha1.IncidentTypeDeviceFailed,
					Agent:        framework.Agent,
					Entity:       incidentv1alpha1.EntityOf(gpuSelector),
					Reason:       f3Reason,
					Revision:     1,
				}))
				g.Expect(incident.Spec.Incidents).To(ContainElement(And(
					HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
					HaveField("Impact", ConsistOf(copiedImpact)),
				)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the drain moves the whole node, and the remediation asks for the reboot of the node")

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
				g.Expect(drained).To(And(Not(BeNil()), HaveField("Reason", incidentv1alpha1.ReasonSucceeded)))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			rebootRequest := f.WaitForRemediationRequest(ctx, rebootName)
			Expect(rebootRequest.Spec.ImpactSelector).To(Equal(nodeSelector))
			Expect(rebootRequest.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
			Expect(rebootRequest.Spec.IncidentRef).To(Equal(incidentRef))

			By("the condition of each stage has the generation of the Incident with the copy")

			Eventually(ctx, func(g Gomega) {
				incident, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())

				atGeneration := HaveField("ObservedGeneration", incident.Generation)
				g.Expect(incident.Status.Conditions).To(ConsistOf(
					And(HaveField("Type", incidentv1alpha1.ConditionQuarantined), atGeneration),
					And(HaveField("Type", incidentv1alpha1.ConditionDrained), atGeneration),
					And(HaveField("Type", incidentv1alpha1.ConditionLogCollected), atGeneration),
					And(HaveField("Type", incidentv1alpha1.ConditionRemediated), atGeneration),
				))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the reboot and the end of the failure of the GPU resolve the copy, and release the node")
			Expect(f.CompleteRemediationRequest(ctx, rebootName, true, "The node rebooted")).To(Succeed())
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
