//go:build e2e

package flows

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The failure of the flow F5: a GPU of a KWOK node, whose recovery is a reboot of the node.
const (
	// f5Reason is the reason of the failure of the GPU.
	f5Reason = "F5GpuFellOffBus"
	// f5GPU is the ID of the failed GPU.
	f5GPU = "gpu-0"
	// f5DeleteTimeout is the timeout of the mode DeleteAfterTimeout: the CRD refuses a timeout under one minute.
	f5DeleteTimeout = time.Minute
)

// f5Policies returns the policy of the flow: one rule quarantines, drains after a timeout, and remediates.
func f5Policies() []client.Object {
	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "e2e-f5"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       "f5-gpu",
				Match:      flowMatch("f5", f5Reason),
				Quarantine: cordonAndTaint(),
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{flowNamespacePrefix("f5") + "*"},
						Mode:       incidentv1alpha1.DrainModeDeleteAfterTimeout,
						Timeout:    &metav1.Duration{Duration: f5DeleteTimeout},
					}},
				},
				Remediation:  &incidentv1alpha1.RemediationPolicy{Enabled: true},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{Enabled: true},
			}},
		},
	}

	return []client.Object{policy}
}

// Flow F5 ends a failure during the drain: the unquarantine stops the drain, and no remediation runs.
var _ = Describe("Flow F5: a failure that ends during the drain", func() {
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: create pods and trigger drain
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: wait for deleteAfterTimeout timer to start
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: send healthy event before deleteAfterTimeout expires
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: pods remain after drain abort
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: node gets uncordoned after healthy event
	// NVSentinel: tests/fault_management_test.go: TestNodeRecoveryDuringDrain: drain label cleared after recovery
	It("stops the drain at the unquarantine when the impact resolves before the timeout, keeps the pods, and skips the "+
		"remediation",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f5", framework.KWOK, 1)[0]
			namespace := createFlowNamespace(ctx, "f5", "timeout")
			failure := framework.NewIncident(nodeName).
				WithDevice(framework.GPU, f5GPU).
				WithReason(f5Reason)
			states := f.RecordStates(ctx, nodeName)

			By("the failure quarantines the node, and the drain waits for the timeout of the pods")
			pods := f.CreatePods(ctx, namespace, nodeName, 1, framework.PodOptions{})
			f.WaitForPodsRunning(ctx, namespace, pods)

			f.Report(ctx, failure)
			waitForQuarantine(ctx, nodeName)
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			start := drainStart(ctx, nodeName)

			By("the resolve of the impact before the timeout stops the drain, and the pods stay after the timeout")
			Expect(time.Now()).To(BeTemporally("<", start.Add(f5DeleteTimeout)))
			f.Report(ctx, failure.Resolved())

			pastTimeout := start.Add(f5DeleteTimeout + framework.NeverTimeout)

			Consistently(ctx, func(g Gomega) {
				for _, name := range pods {
					pod, err := f.GetPod(ctx, namespace, name)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(pod.DeletionTimestamp).To(BeNil(), "the pod %s/%s has a deletion timestamp", namespace, name)
					g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), "the phase of the pod %s/%s", namespace, name)
				}
			}).
				WithTimeout(max(time.Until(pastTimeout), framework.NeverTimeout)).
				WithPolling(framework.Interval).
				Should(Succeed())

			By("the unquarantine skips the remediation and the validation, and the Incident goes")

			unquarantined := waitForUnquarantine(ctx, nodeName, states)

			remediated := meta.FindStatusCondition(unquarantined.Status.Conditions, incidentv1alpha1.ConditionRemediated)
			Expect(remediated).To(BeNil(), "no remediation ran, so the quarantine lifts at once")
			Expect(unquarantined.Status.Remediation).To(BeNil(), "no remediation")

			quarantined := meta.FindStatusCondition(unquarantined.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
			Expect(quarantined).To(And(
				HaveField("Reason", incidentv1alpha1.ReasonUnquarantined),
				HaveField("Message", "Unquarantined"),
			))

			remediationRequests, err := f.RemediationRequestsOfIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(remediationRequests).To(BeEmpty())

			rebootName := framework.RemediationRequestName(
				nodeName,
				framework.NodeSelector(nodeName),
				framework.DefaultAction,
			)
			err = f.Client.Get(ctx, client.ObjectKey{Name: rebootName}, &incidentv1alpha1.RemediationRequest{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the RemediationRequest %s of the reboot: %v", rebootName, err)
		})
})
