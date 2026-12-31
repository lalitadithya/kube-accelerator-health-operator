//go:build e2e

package flows

import (
	"context"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The names of F2.
const (
	// f2Reason is the reason of the failed GPU, as XID 119: a timeout of the GSP RPC, which a reset of the GPU repairs.
	f2Reason = "F2GspRpcTimeout"
	// f2Policy is the PipelinePolicy of F2.
	f2Policy = "e2e-f2"
	// f2Rule is the rule of F2, which the remediation status names.
	f2Rule = "f2-gpu-reset"
)

// f2Policies returns the PipelinePolicy of F2: a quarantine, an eviction of the pods, and a remediation with no test.
func f2Policies() []client.Object {
	return []client.Object{&incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: f2Policy},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name:       f2Rule,
				Match:      flowMatch("f2", f2Reason),
				Quarantine: cordonAndTaint(),
				Drain: &incidentv1alpha1.DrainPolicy{
					Enabled: true,
					PodPolicies: []incidentv1alpha1.PodPolicy{{
						Namespaces: []string{flowNamespacePrefix("f2") + "*"},
						Mode:       incidentv1alpha1.DrainModeEvict,
					}},
				},
				Remediation:  &incidentv1alpha1.RemediationPolicy{Enabled: true},
				Revalidation: &incidentv1alpha1.RevalidationPolicy{Enabled: true},
			}},
		},
	}}
}

// The failed GPU of a real worker: only the pod of the GPU leaves the node, and a reset of the GPU repairs it.
var _ = Describe("Flow F2: a GPU device", func() {
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can start node label watcher
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can send fatal health event
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Node is cordoned
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Wait for pod leveraging GPU to be drained
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Confirm pods not leveraging GPU not drained
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerPartialDrain
	// NVSentinel: tests/node_drainer_test.go: TestNodeDrainerPartialDrain: Execute partial drain
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: GPUReset CR is created and completes
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Can send healthy event
	// NVSentinel: tests/gpu_reset_test.go: TestGPUReset: Node is uncordoned
	It("quarantines the node of a failed GPU, drains only the pod of the GPU, resets the GPU, and unquarantines the node "+
		"with no test",
		func(ctx SpecContext) {
			nodeName := selectFlowNodes(ctx, "f2", framework.Real, 1)[0]
			namespace := createFlowNamespace(ctx, "f2", "gpu-reset")

			otherPods := f.CreatePods(ctx, namespace, nodeName, 2, framework.PodOptions{})
			gpuPods := f.CreateGPUPods(ctx, namespace, nodeName, 1)
			f.WaitForPodsRunning(ctx, namespace, append(slices.Clone(otherPods), gpuPods...))

			By("the node-agent writes the GPU of the pod")

			gpuID := f.PodGPU(ctx, namespace, gpuPods[0])
			GinkgoWriter.Printf("The pod %s uses the GPU %s\n", gpuPods[0], gpuID)

			gpuSelector := framework.DeviceSelector(framework.GPU, gpuID)
			states := f.RecordStates(ctx, nodeName)

			By("the quarantine of the node for the failed GPU")
			Expect(states.States()).To(BeEmpty(), "the node %s has a state before its failure", nodeName)

			f.Report(ctx, framework.NewGPUIncident(nodeName, gpuID).WithReason(f2Reason))
			waitForQuarantine(ctx, nodeName)

			By("the drain moves only the pod of the GPU")
			f.WaitForPodsDeleted(ctx, namespace, gpuPods)
			f.ConsistentlyPodsExist(ctx, namespace, otherPods)

			drained := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(drained.Message).To(Equal("Drained the pods of " + framework.GPU + " " + gpuID))

			incident, err := f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())
			Expect(incident.Status.Drain).NotTo(BeNil())
			Expect(incident.Status.Drain).To(HaveField("Plan.Devices", ConsistOf(gpuSelector)))

			By("the reset of the GPU, and the wait for the resolve of the impact")

			remediationRequestName := framework.RemediationRequestName(nodeName, gpuSelector, framework.ComponentReset)
			remediationRequest := f.WaitForRemediationRequest(ctx, remediationRequestName)
			Expect(remediationRequest.Spec.ImpactSelector).To(Equal(gpuSelector))
			Expect(remediationRequest.Spec.RecoveryAction).To(Equal(framework.ComponentReset))
			Expect(remediationRequest.Spec.IncidentRef).To(Equal(f.IncidentRef(nodeName)))

			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
			)

			Expect(f.CompleteRemediationRequest(ctx, remediationRequestName, true, "The GPU reset")).To(Succeed())
			Consistently(ctx, func() *metav1.Condition {
				return f.Condition(ctx, nodeName, incidentv1alpha1.ConditionRemediated)
			}).
				WithTimeout(framework.NeverTimeout).
				WithPolling(framework.Interval).
				Should(HaveField("Reason", incidentv1alpha1.ReasonInProgress), "the remediation waits for the impacts to resolve")

			f2ExpectResetPlan(ctx, nodeName, gpuSelector)

			By("the unquarantine with no test after the resolve of the impact")
			f.Report(ctx, framework.NewGPUIncident(nodeName, gpuID).WithReason(f2Reason).Resolved())

			unquarantined := waitForUnquarantine(ctx, nodeName, states)
			remediatedReason := incidentv1alpha1.ConditionReason(
				unquarantined.Status.Conditions,
				incidentv1alpha1.ConditionRemediated,
			)
			Expect(remediatedReason).To(Equal(incidentv1alpha1.ReasonSucceeded))
		})
})

// f2ExpectResetPlan checks that the remediation status of the node has the reset of the GPU and no test.
func f2ExpectResetPlan(ctx context.Context, nodeName string, gpuSelector incidentv1alpha1.EntitySelector) {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Remediation).NotTo(BeNil(), "the Incident %s has no remediation status", nodeName)

	remediated := meta.FindStatusCondition(incident.Status.Conditions, incidentv1alpha1.ConditionRemediated)
	Expect(remediated).NotTo(BeNil(), "the Incident %s has no condition Remediated", nodeName)
	Expect(remediated.ObservedGeneration).To(BeNumerically(">", 0), "the plan records no generation")
	Expect(remediated.ObservedGeneration).To(
		BeNumerically("<=", incident.Generation),
		"the plan records a generation that the Incident does not have",
	)

	Expect(*incident.Status.Remediation).To(Equal(incidentv1alpha1.RemediationStatus{
		Plan: &incidentv1alpha1.RemediationPlan{
			Type: incidentv1alpha1.IncidentTypeDeviceFailed,
			Targets: []incidentv1alpha1.RemediationTarget{{
				Entity: gpuSelector,
				RecoveryLadder: []incidentv1alpha1.RecoveryStep{{
					Scope:  incidentv1alpha1.ScopeDevice,
					Action: framework.ComponentReset,
				}},
				Revision: 1,
			}},
		},
		Rule: f2Rule,
	}))
}
