//go:build e2e

package flows

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The failure of F6 and the drain of its pods.
const (
	// f6Reason is the reason of the failure of F6: a fault of a GPU whose recovery reboots the node.
	f6Reason = "F6GpuFatalError"
	// f6GPU is the ID of the failed GPU.
	f6GPU = "gpu-0"
	// f6DrainTimeout is the timeout of the mode DeleteAfterTimeout: the shortest timeout that the CRD accepts.
	f6DrainTimeout = time.Minute
)

// f6Policies returns the PipelinePolicy of F6: a quarantine, a drain with DeleteAfterTimeout, and a remediation.
func f6Policies() []client.Object {
	return []client.Object{&incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f6"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       "f6-operator",
				Match:      flowMatch("f6", f6Reason),
				Quarantine: cordonAndTaint(),
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{flowNamespacePrefix("f6") + "*"},
						Mode:       incidentv1alpha1.DrainModeDeleteAfterTimeout,
						Timeout:    &metav1.Duration{Duration: f6DrainTimeout},
					}},
				},
				Remediation: &incidentv1alpha1.RemediationPolicy{Enabled: true},
			}},
		},
	}}
}

// f6Failure returns the report of the fault of a GPU of the node, whose recovery ladder reboots the node.
func f6Failure(nodeName string) *framework.IncidentBuilder {
	return framework.NewIncident(nodeName).
		WithReason(f6Reason).
		WithDevice(framework.GPU, f6GPU).
		WithLadder(framework.Step(incidentv1.ScopeType_NODE, framework.DefaultAction))
}

// f6Incident reads the Incident of the node.
func f6Incident(ctx context.Context, nodeName string) *incidentv1alpha1.Incident {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())

	return incident
}

// f6WaitForCordon waits until the node has its cordon.
// NVSentinel: tests/helpers/kube.go: WaitForNodesCordonState
func f6WaitForCordon(ctx context.Context, nodeName string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s has no cordon", nodeName)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// f6SetPaused sets spec.responsePaused of the Incident of the node, as an operator does with kubectl patch.
func f6SetPaused(ctx context.Context, nodeName string, paused bool) {
	GinkgoHelper()

	patch := client.RawPatch(types.MergePatchType, fmt.Appendf(nil, `{"spec":{"responsePaused":%t}}`, paused))
	incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}
	Expect(f.Client.Patch(ctx, incident, patch)).To(Succeed())
}

// f6ExpectHeld checks that the quarantine holds the node with its cordon and its taint, and the remediation runs.
func f6ExpectHeld(ctx context.Context, g Gomega, nodeName string) {
	incident, err := f.GetIncident(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())

	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	g.Expect(quarantined).To(BeTrue(), "no quarantine holds the node %s", nodeName)

	remediatedReason := incidentv1alpha1.ConditionReason(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)
	g.Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonInProgress))

	node, err := f.GetNode(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s has no cordon", nodeName)
	g.Expect(node.Spec.Taints).To(ContainElement(And(
		HaveField("Key", quarantineTaint.Key),
		HaveField("Value", quarantineTaint.Value),
		HaveField("Effect", quarantineTaint.Effect),
	)))
}

// F6 is the flow of an operator: an uncordon during the drain, a pause, refused writes, and the release.
var _ = Describe("Flow F6: an operator", func() {
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: wait for deleteAfterTimeout timer to start
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify FQ detects manual uncordon and sets annotation
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify ND stops draining (label removed)
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify pods survive past deleteAfterTimeout deadline
	// NVSentinel: tests/fault_management_test.go: TestManualUncordonPropagation: verify FR never created CR for cancelled drain
	It("holds the node through an uncordon, a pause and refused writes, and releases it after the reboot",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f6", framework.KWOK, 1)[0]
			namespace := createFlowNamespace(ctx, "f6", "delete-after-timeout")
			states := f.RecordStates(ctx, nodeName)
			rebootRequestName := framework.RemediationRequestName(
				nodeName,
				framework.NodeSelector(nodeName),
				framework.DefaultAction,
			)

			By("the failure quarantines the node, and the drain of the mode DeleteAfterTimeout starts")

			pods := f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
			f.WaitForPodsRunning(ctx, namespace, pods)

			f.Report(ctx, f6Failure(nodeName))
			waitForQuarantine(ctx, nodeName)
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			quarantine := f6Incident(ctx, nodeName).Status.Quarantine
			start := drainStart(ctx, nodeName)

			By("the quarantine cordons the node again after the operator uncordons it")

			Expect(f.Cordon(ctx, nodeName, false)).To(Succeed())
			f6WaitForCordon(ctx, nodeName)

			incident := f6Incident(ctx, nodeName)
			quarantinedReason := incidentv1alpha1.ConditionReason(
				incident.Status.Conditions,
				incidentv1alpha1.ConditionQuarantined,
			)
			Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
			Expect(incident.Status.Quarantine).To(Equal(quarantine))

			By("the drain goes on from its start")

			Consistently(ctx, func(g Gomega) {
				drained := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionDrained)
				g.Expect(drained).To(HaveField("Reason", incidentv1alpha1.ReasonInProgress))
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Expect(drainStart(ctx, nodeName)).To(BeTemporally("==", start))

			By("the timeout deletes the pods, and the drain ends")

			f.WaitForPodsDeleted(ctx, namespace, pods)
			Expect(time.Now()).To(BeTemporally(">=", start.Add(f6DrainTimeout)))

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			By("the remediation requests the reboot of the node, with a reference to the Incident")

			rebootRequest := f.WaitForRemediationRequest(ctx, rebootRequestName)
			Expect(rebootRequest.Spec.RecoveryAction).To(Equal(framework.DefaultAction))
			Expect(rebootRequest.Spec.IncidentRef).To(Equal(f.IncidentRef(nodeName)))

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			By("the operator pauses the response, and the user cannot resolve an impact or create an Incident")

			f6SetPaused(ctx, nodeName, true)

			Eventually(ctx, func(g Gomega) {
				current, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())

				resolved := current.DeepCopy()
				for _, entry := range resolved.Spec.Incidents {
					for i := range entry.Impact {
						entry.Impact[i].Resolved = true
					}
				}

				err = f.Client.Update(ctx, resolved)
				if err == nil {
					StopTrying("the API accepted the resolve of an impact by a user").Now()
				}

				g.Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
				g.Expect(err).To(MatchError(ContainSubstring("a user changes only responsePaused")))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			node, err := f.GetNode(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())

			userIncident := &incidentv1alpha1.Incident{
				ObjectMeta: metav1.ObjectMeta{Name: nodeName + "-user"},
				Spec: incidentv1alpha1.IncidentSpec{
					NodeMeta: &incidentv1alpha1.NodeMeta{Name: node.Name, UID: node.UID},
				},
			}
			err = f.Client.Create(ctx, userIncident, client.DryRunAll)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("only the API server creates an Incident")))

			By("the end of the reboot and of the failure lifts nothing while the response is paused")

			Expect(f.CompleteRemediationRequest(ctx, rebootRequestName, true, "The node rebooted")).To(Succeed())
			f.Report(ctx, f6Failure(nodeName).Resolved())

			Eventually(ctx, func(g Gomega) {
				current, err := f.GetIncident(ctx, nodeName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(current.Spec.ResponsePaused).To(BeTrue())
				g.Expect(incidentv1alpha1.IncidentResolved(&current.Spec)).To(BeTrue(), "the Incident records the end")
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Consistently(ctx, func(g Gomega) {
				f6ExpectHeld(ctx, g, nodeName)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the end of the pause lets the remediation finish, and the release deletes the Incident")

			f6SetPaused(ctx, nodeName, false)

			released := waitForRelease(ctx, nodeName, states)
			remediatedReason := incidentv1alpha1.ConditionReason(
				released.Status.Conditions,
				incidentv1alpha1.ConditionRemediated,
			)
			Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
		})
})
