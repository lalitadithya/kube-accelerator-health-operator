//go:build e2e

package pipeline

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// policyName is the name of the PipelinePolicy of the suite.
const policyName = "e2e-pipeline"

// The names of the rules of the policy, which the conditions of an Incident name.
const (
	// basicMatchRule is the name of the quarantine rule of basic-matching-configmap.yaml.
	basicMatchRule = "basic-match-rule"
	// gpuFatalErrorRule is the name of the quarantine rule of the GPU fatal errors.
	gpuFatalErrorRule = "gpu-fatal-error"
	// allModesRule is the name of the drain rule of nd-all-modes.yaml.
	allModesRule = "all-modes"
	// failedNodesRule is the name of the remediation rule with no test.
	failedNodesRule = "failed-nodes"
	// postRebootValidation is the name of the remediation rule with a test after a reboot.
	postRebootValidation = "post-reboot-validation"
	// collectLogsRule is the name of the log collection rule of logCollectionPolicies.
	collectLogsRule = "collect-logs"
)

// The prefixes of the namespaces of the pods, one for each mode of nd-all-modes.yaml.
const (
	// immediatePrefix starts the namespaces of the pods of the mode Evict.
	immediatePrefix = "e2e-pipeline-immediate"
	// allowCompletionPrefix starts the namespaces of the pods of the mode WaitForCompletion.
	allowCompletionPrefix = "e2e-pipeline-allowcompletion"
	// deleteTimeoutPrefix starts the namespaces of the pods of the mode DeleteAfterTimeout.
	deleteTimeoutPrefix = "e2e-pipeline-delete-timeout"
)

// deleteAfterTimeout is the timeout of the mode DeleteAfterTimeout: deleteAfterTimeoutMinutes of nd-all-modes.yaml.
const deleteAfterTimeout = time.Minute

// dcgmDiagTest is the ValidationTest after a reboot, as in basic-matching-configmap.yaml.
const dcgmDiagTest = "dcgm-diag-test"

// failedTypes matches each failed entry of a node or of a device.
const failedTypes = "incident.type in ['NodeFailed', 'DeviceFailed']"

// aggregatedNodeHealthTaint is the taint of basic-matching-configmap.yaml.
var aggregatedNodeHealthTaint = corev1.Taint{
	Key:    "AggregatedNodeHealth",
	Value:  "False",
	Effect: corev1.TaintEffectNoSchedule,
}

// smokePolicies are the policies of the smoke tests: basic-matching-configmap.yaml and nd-all-modes.yaml.
func smokePolicies() []client.Object {
	return []client.Object{pipelinePolicy(basicMatchQuarantine()), dcgmDiagTestPolicy()}
}

// defaultPolicies are the policies of the fault management tests: the GPU fatal error rule, and nd-all-modes.yaml.
func defaultPolicies() []client.Object {
	return []client.Object{pipelinePolicy(gpuFatalErrorQuarantine()), dcgmDiagTestPolicy()}
}

// logCollectionPolicies are defaultPolicies with a rule that collects the logs of the node of each entry.
func logCollectionPolicies() []client.Object {
	policy := pipelinePolicy(gpuFatalErrorQuarantine())
	policy.Spec.Rules = append(policy.Spec.Rules, incidentv1alpha1.PipelineRule{
		Name:          collectLogsRule,
		Match:         incidentMatch(failedTypes),
		LogCollection: &incidentv1alpha1.LogCollectionSection{Enabled: true},
	})

	return []client.Object{policy, dcgmDiagTestPolicy()}
}

// pipelinePolicy returns the PipelinePolicy of the suite with the quarantine rule, and the rules of the other stages.
func pipelinePolicy(quarantine incidentv1alpha1.PipelineRule) *incidentv1alpha1.PipelinePolicy {
	return &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{
				quarantine,
				allModesDrain(),
				failedNodesRemediation(),
				postRebootRevalidation(),
			},
		},
	}
}

// basicMatchQuarantine is the rule of basic-matching-configmap.yaml. It cordons and taints a node for each entry.
func basicMatchQuarantine() incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:  basicMatchRule,
		Match: incidentMatch(failedTypes),
		Quarantine: &incidentv1alpha1.QuarantineSection{
			Enabled: true,
			Cordon:  &incidentv1alpha1.Cordon{},
			Taint:   &aggregatedNodeHealthTaint,
		},
	}
}

// gpuFatalErrorQuarantine is the quarantine rule of the GPU fatal errors: it only cordons.
func gpuFatalErrorQuarantine() incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:       gpuFatalErrorRule,
		Match:      incidentMatch(failedTypes),
		Quarantine: &incidentv1alpha1.QuarantineSection{Enabled: true, Cordon: &incidentv1alpha1.Cordon{}},
	}
}

// allModesDrain is the drain rule of nd-all-modes.yaml: the namespaces of each prefix have their own mode.
func allModesDrain() incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name: allModesRule,
		Match: incidentv1alpha1.Match{
			All: []incidentv1alpha1.Rule{{
				Kind:       incidentv1alpha1.RuleKindNode,
				Expression: "true",
			}},
		},
		Drain: &incidentv1alpha1.DrainSection{
			Enabled: true,
			Policies: []incidentv1alpha1.PodPolicy{
				{
					Namespaces: []string{immediatePrefix + "-*"},
					Mode:       incidentv1alpha1.DrainModeEvict,
				},
				{
					Namespaces: []string{allowCompletionPrefix + "-*"},
					Mode:       incidentv1alpha1.DrainModeWaitForCompletion,
				},
				{
					Namespaces: []string{deleteTimeoutPrefix + "-*"},
					Mode:       incidentv1alpha1.DrainModeDeleteAfterTimeout,
					Timeout:    &metav1.Duration{Duration: deleteAfterTimeout},
				},
			},
		},
	}
}

// failedNodesRemediation is the remediation rule of the suite: it remediates each entry with no test.
func failedNodesRemediation() incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:         failedNodesRule,
		Match:        incidentMatch(failedTypes),
		Remediation:  &incidentv1alpha1.RemediationSection{Enabled: true},
		Revalidation: &incidentv1alpha1.RevalidationSection{Enabled: true},
	}
}

// postRebootRevalidation is the rule of a reboot, with dcgmDiagTest as basic-matching-configmap.yaml, and remediates.
func postRebootRevalidation() incidentv1alpha1.PipelineRule {
	return incidentv1alpha1.PipelineRule{
		Name:     postRebootValidation,
		Priority: 10,
		Match: incidentMatch("incident.type == 'NodeFailed' && incident.impact.exists(i, " +
			"i.recoveryLadder != null && i.recoveryLadder.exists(s, s.action == 'REBOOT'))"),
		Remediation: &incidentv1alpha1.RemediationSection{Enabled: true},
		Revalidation: &incidentv1alpha1.RevalidationSection{
			Enabled: true,
			Tests:   []incidentv1alpha1.ValidationTestReference{{Name: dcgmDiagTest}},
		},
	}
}

// dcgmDiagTestJob is the template of dcgmDiagTestPolicy: a Job that passes with `/pause -v` of the pause image of kind.
const dcgmDiagTestJob = `{"apiVersion": "batch/v1", "kind": "Job", "spec": {"template": {"spec": {"containers": [` +
	`{"name": "test", "image": "` + framework.PauseImage + `", "command": ["/pause", "-v"]}]}}}}`

// dcgmDiagTestPolicy is a simulated dcgmDiagTest that passes at once, as examples/validationtest-simulated.yaml.
func dcgmDiagTestPolicy() *incidentv1alpha1.ValidationTest {
	return &incidentv1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: dcgmDiagTest},
		Spec: incidentv1alpha1.ValidationTestSpec{
			Template:         &runtime.RawExtension{Raw: []byte(dcgmDiagTestJob)},
			SuccessCondition: &incidentv1alpha1.ConditionMatch{Type: "Complete", Status: metav1.ConditionTrue},
			FailureCondition: &incidentv1alpha1.ConditionMatch{Type: "Failed", Status: metav1.ConditionTrue},
			Timeout:          &metav1.Duration{Duration: 5 * time.Minute},
		},
	}
}

// incidentMatch matches the entries for which expression is true.
func incidentMatch(expression string) incidentv1alpha1.Match {
	return incidentv1alpha1.Match{
		All: []incidentv1alpha1.Rule{{
			Kind:       incidentv1alpha1.RuleKindIncident,
			Expression: expression,
		}},
	}
}
