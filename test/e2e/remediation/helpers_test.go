//go:build e2e

package remediation

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// policyName is the name of each policy of the suite.
const policyName = "e2e-remediation"

// workloadPrefix starts the namespaces of the workloads, whose pods are the only pods that the drain rule evicts.
const workloadPrefix = "e2e-remediation-"

// basicMatchTaint is the taint of the quarantine, as the taint of `basic-matching-configmap.yaml`.
var basicMatchTaint = corev1.Taint{
	Key:    "AggregatedNodeHealth",
	Value:  "False",
	Effect: corev1.TaintEffectNoSchedule,
}

// The GPU test of the suite, which only the impacts with gpuTestReason get.
const (
	// gpuTestReason is the reason of the GPU impacts whose remediation rule names gpuTest.
	gpuTestReason = "GpuRowRemapFailure"
	// gpuTest is the stand-in GPU test: it passes only with a bus bandwidth of 400 GB/s in the status of its run.
	gpuTest = "e2e-gpu-bandwidth"
	// gpuTestRunner is the template of gpuTest: a resource of the stand-in test runner of gpuRunnerGVK.
	gpuTestRunner = `{"apiVersion": "e2e.accelerator-health.node.x-k8s.io/v1alpha1", "kind": "BandwidthTest", ` +
		`"spec": {}}`
	// runSucceeded is the condition of a run of the stand-in test runner that ended.
	runSucceeded = "Succeeded"
	// runFailed is the condition of a run of the stand-in test runner that failed.
	runFailed = "Failed"
)

// gpuRunnerGVK is the kind of the stand-in test runner of gpuTest, whose runs the specs end.
var gpuRunnerGVK = schema.GroupVersionKind{
	Group:   "e2e.accelerator-health.node.x-k8s.io",
	Version: "v1alpha1",
	Kind:    "BandwidthTest",
}

// pipelinePolicies returns gpuTest and the policy of the suite: a rule for each stage, and a rule that names gpuTest.
func pipelinePolicies() []client.Object {
	failed := incidentv1alpha1.Rule{
		Kind:       incidentv1alpha1.RuleKindIncident,
		Expression: "incident.type in ['NodeFailed', 'DeviceFailed']",
	}
	tested := incidentv1alpha1.Rule{
		Kind:       incidentv1alpha1.RuleKindIncident,
		Expression: "incident.impact.exists(i, i.reason == '" + gpuTestReason + "')",
	}

	policy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{
				{
					Name:  "basic-match-rule",
					Match: incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{failed}},
					Quarantine: &incidentv1alpha1.QuarantineSection{
						Enabled: true,
						Cordon:  &incidentv1alpha1.Cordon{},
						Taint:   &basicMatchTaint,
					},
				},
				{
					Name: "all-nodes",
					Match: incidentv1alpha1.Match{
						All: []incidentv1alpha1.Rule{{
							Kind:       incidentv1alpha1.RuleKindNode,
							Expression: "true",
						}},
					},
					Drain: &incidentv1alpha1.DrainSection{
						Enabled: true,
						Policies: []incidentv1alpha1.PodPolicy{{
							Namespaces: []string{workloadPrefix + "*"},
							Mode:       incidentv1alpha1.DrainModeEvict,
						}},
					},
				},
				{
					Name:         "default",
					Match:        incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{failed}},
					Remediation:  &incidentv1alpha1.RemediationSection{Enabled: true},
					Revalidation: &incidentv1alpha1.RevalidationSection{Enabled: true},
				},
				{
					Name:        "gpu-test",
					Priority:    10,
					Match:       incidentv1alpha1.Match{All: []incidentv1alpha1.Rule{failed, tested}},
					Remediation: &incidentv1alpha1.RemediationSection{Enabled: true},
					Revalidation: &incidentv1alpha1.RevalidationSection{
						Enabled: true,
						Tests:   []incidentv1alpha1.ValidationTestReference{{Name: gpuTest}},
					},
				},
			},
		},
	}

	validationTest := &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: gpuTest},
		Spec: incidentv1alpha1.ValidationTestSpec{
			Template:         &runtime.RawExtension{Raw: []byte(gpuTestRunner)},
			NodesPath:        "spec.nodes",
			SuccessCondition: &incidentv1alpha1.ConditionMatch{Type: runSucceeded, Status: metav1.ConditionTrue},
			FailureCondition: &incidentv1alpha1.ConditionMatch{Type: runFailed, Status: metav1.ConditionTrue},
			PassIf:           `double(status.busBandwidthGBps) >= 400.0`,
			Timeout:          &metav1.Duration{Duration: 5 * time.Minute},
		},
	}

	return []client.Object{policy, validationTest}
}

// waitForQuarantine waits until the node has the cordon and the taint, and the condition Quarantined is Succeeded.
func waitForQuarantine(ctx context.Context, nodeName string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		node, err := f.GetNode(ctx, nodeName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s is not cordoned", nodeName)
		g.Expect(node.Spec.Taints).To(ContainElement(And(
			HaveField("Key", basicMatchTaint.Key),
			HaveField("Value", basicMatchTaint.Value),
			HaveField("Effect", basicMatchTaint.Effect),
		)))
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	condition := f.WaitForCondition(
		ctx,
		nodeName,
		incidentv1alpha1.ConditionQuarantined,
		metav1.ConditionTrue,
		incidentv1alpha1.ReasonSucceeded,
	)
	Expect(condition.Message).To(Equal("Quarantined"))
}

// waitForRelease waits for the release of the node, checks it, and returns the last version of its Incident.
func waitForRelease(ctx context.Context, nodeName string, states *framework.StateRecorder) *incidentv1alpha1.Incident {
	GinkgoHelper()

	released := states.WaitForDeletion(ctx)
	quarantinedReason := incidentv1alpha1.ConditionReason(
		released.Status.Conditions,
		incidentv1alpha1.ConditionQuarantined,
	)
	Expect(quarantinedReason).To(Equal(incidentv1alpha1.ReasonUnquarantined))

	node, err := f.GetNode(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(node.Spec.Unschedulable).To(BeFalse(), "the release did not uncordon the node %s", nodeName)
	Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))

	return released
}

// expectRemediation checks that the remediation section of the node is want, apart from the generation.
func expectRemediation(ctx context.Context, nodeName string, want incidentv1alpha1.RemediationStatus) {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, nodeName)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Remediation).NotTo(BeNil(), "the Incident %s has no remediation section", nodeName)

	got := incident.Status.Remediation.DeepCopy()
	Expect(got.ObservedGeneration).To(BeNumerically(">", 0), "the decision records no generation")
	Expect(got.ObservedGeneration).To(
		BeNumerically("<=", incident.Generation),
		"the decision records a generation that the Incident does not have",
	)

	got.ObservedGeneration = 0
	Expect(*got).To(Equal(want))
}

// planOf returns the remediation section of the suite policy: a plan with no test for one impact of the entry type.
func planOf(
	entryType incidentv1alpha1.IncidentType,
	entity incidentv1alpha1.EntitySelector,
	ladder ...incidentv1alpha1.RecoveryStep,
) incidentv1alpha1.RemediationStatus {
	return incidentv1alpha1.RemediationStatus{
		Plan: &incidentv1alpha1.RemediationPlan{
			Type: entryType,
			Targets: []incidentv1alpha1.RemediationTarget{{
				Entity:         entity,
				RecoveryLadder: ladder,
				Occurrence:     1,
			}},
		},
		Policy: policyName,
	}
}

// endGPURun ends the run of gpuTest of the ValidationRequest with the condition runSucceeded and the bus bandwidth.
func endGPURun(ctx context.Context, validationRequestName string, busBandwidthGBps int64) {
	GinkgoHelper()

	run := &unstructured.Unstructured{}

	Eventually(ctx, func(g Gomega) {
		runs := &unstructured.UnstructuredList{}
		runs.SetGroupVersionKind(gpuRunnerGVK.GroupVersion().WithKind(gpuRunnerGVK.Kind + "List"))
		g.Expect(f.Client.List(ctx, runs, client.InNamespace(framework.Namespace))).To(Succeed())

		var controlled []unstructured.Unstructured

		for _, item := range runs.Items {
			owner := metav1.GetControllerOf(&item)

			isControlled := owner != nil && owner.Kind == "ValidationRequest" && owner.Name == validationRequestName
			if isControlled {
				controlled = append(controlled, item)
			}
		}

		g.Expect(controlled).To(HaveLen(1))
		run = &controlled[0]
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())

	base := run.DeepCopy()
	condition := map[string]any{
		"type":               runSucceeded,
		"status":             string(metav1.ConditionTrue),
		"reason":             "RunEnded",
		"message":            "The run ended",
		"lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
	}

	Expect(unstructured.SetNestedSlice(run.Object, []any{condition}, "status", "conditions")).To(Succeed())
	Expect(unstructured.SetNestedField(run.Object, busBandwidthGBps, "status", "busBandwidthGBps")).To(Succeed())
	Expect(f.Client.Status().Patch(ctx, run, client.MergeFrom(base))).To(Succeed())
}
