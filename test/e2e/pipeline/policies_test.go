//go:build e2e

package pipeline

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// policyName is the name of the PipelinePolicy of the suite.
const policyName = "e2e-pipeline"

// The names of the rules of the policy, which the conditions of an Incident name.
const (
	// basicMatchRule is the name of the quarantine rule of basic-matching-configmap.yaml.
	basicMatchRule = "basic-match-rule"
	// gpuFatalErrorRule is the name of the quarantine rule of the GPU fatal errors of the Tilt environment.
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

// The prefixes of the namespaces of the pods, one for each mode of nd-all-modes.yaml of NVSentinel.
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

// dcgmDiagTest is the ValidationTest after a reboot, as in the validation rule set of basic-matching-configmap.yaml.
const dcgmDiagTest = "dcgm-diag-test"

// failedTypes matches each failure of a node or of a device, as the fatal health events of NVSentinel.
const failedTypes = "incident.type in ['NodeFailed', 'DeviceFailed']"

// aggregatedNodeHealthTaint is the taint of basic-matching-configmap.yaml.
var aggregatedNodeHealthTaint = corev1.Taint{
	Key: "AggregatedNodeHealth", Value: "False", Effect: corev1.TaintEffectNoSchedule,
}

// smokePolicies are the policies of the smoke tests: basic-matching-configmap.yaml and nd-all-modes.yaml of NVSentinel.
func smokePolicies() []client.Object {
	return []client.Object{pipelinePolicy(basicMatchQuarantine()), dcgmDiagTestPolicy()}
}

// defaultPolicies are the policies of the fault management tests: the Tilt environment of NVSentinel, and nd-all-modes.
func defaultPolicies() []client.Object {
	return []client.Object{pipelinePolicy(gpuFatalErrorQuarantine()), dcgmDiagTestPolicy()}
}

// logCollectionPolicies are defaultPolicies with a rule that collects the logs of the node of each failure.
func logCollectionPolicies() []client.Object {
	policy := pipelinePolicy(gpuFatalErrorQuarantine())
	policy.Spec.Rules = append(policy.Spec.Rules, v1alpha1.PipelineRule{
		Name:          collectLogsRule,
		Match:         incidentMatch(failedTypes),
		LogCollection: &v1alpha1.LogCollectionSection{Enabled: true},
	})

	return []client.Object{policy, dcgmDiagTestPolicy()}
}

// pipelinePolicy returns the PipelinePolicy of the suite with the quarantine rule, and the rules of the other stages.
func pipelinePolicy(quarantine v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{
			quarantine, allModesDrain(), failedNodesRemediation(), postRebootRevalidation(),
		}},
	}
}

// basicMatchQuarantine is the rule of basic-matching-configmap.yaml. It cordons and taints a node for each failure.
func basicMatchQuarantine() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:  basicMatchRule,
		Match: incidentMatch(failedTypes),
		Quarantine: &v1alpha1.QuarantineSection{
			Enabled: true,
			Cordon:  &v1alpha1.Cordon{},
			Taint:   &aggregatedNodeHealthTaint,
		},
	}
}

// gpuFatalErrorQuarantine is the GPU fatal error rule set of the Tilt environment of NVSentinel: it only cordons.
func gpuFatalErrorQuarantine() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:       gpuFatalErrorRule,
		Match:      incidentMatch(failedTypes),
		Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}},
	}
}

// allModesDrain is the drain rule of nd-all-modes.yaml: the namespaces of each prefix have their own mode.
func allModesDrain() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name: allModesRule,
		Match: v1alpha1.Match{All: []v1alpha1.Rule{{
			Kind:       v1alpha1.RuleKindNode,
			Expression: "true",
		}}},
		Drain: &v1alpha1.DrainSection{Enabled: true, Policies: []v1alpha1.PodPolicy{
			{Namespaces: []string{immediatePrefix + "-*"}, Mode: v1alpha1.DrainModeEvict},
			{Namespaces: []string{allowCompletionPrefix + "-*"}, Mode: v1alpha1.DrainModeWaitForCompletion},
			{
				Namespaces: []string{deleteTimeoutPrefix + "-*"},
				Mode:       v1alpha1.DrainModeDeleteAfterTimeout,
				Timeout:    &metav1.Duration{Duration: deleteAfterTimeout},
			},
		}},
	}
}

// failedNodesRemediation is the remediation rule of the suite: it remediates each failure with no test, as Tilt does.
func failedNodesRemediation() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:         failedNodesRule,
		Match:        incidentMatch(failedTypes),
		Remediation:  &v1alpha1.RemediationSection{Enabled: true},
		Revalidation: &v1alpha1.RevalidationSection{Enabled: true},
	}
}

// postRebootRevalidation is the rule of a reboot, with dcgmDiagTest as basic-matching-configmap.yaml, and remediates.
func postRebootRevalidation() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:     postRebootValidation,
		Priority: 10,
		Match: incidentMatch("incident.type == 'NodeFailed' && incident.impact.exists(i, " +
			"i.recoveryLadder != null && i.recoveryLadder.exists(s, s.action == 'REBOOT'))"),
		Remediation: &v1alpha1.RemediationSection{Enabled: true},
		Revalidation: &v1alpha1.RevalidationSection{
			Enabled: true,
			Tests:   []v1alpha1.ValidationTestReference{{Name: dcgmDiagTest}},
		},
	}
}

// dcgmDiagTestJob is the template of dcgmDiagTestPolicy: a Job that passes with `/pause -v` of the pause image of kind.
const dcgmDiagTestJob = `{"apiVersion": "batch/v1", "kind": "Job", "spec": {"template": {"spec": {"containers": [` +
	`{"name": "test", "image": "` + framework.PauseImage + `", "command": ["/pause", "-v"]}]}}}}`

// dcgmDiagTestPolicy is a simulated dcgmDiagTest that passes at once, as examples/validationtest-simulated.yaml.
func dcgmDiagTestPolicy() *v1alpha1.ValidationTest {
	return &v1alpha1.ValidationTest{
		ObjectMeta: metav1.ObjectMeta{Name: dcgmDiagTest},
		Spec: v1alpha1.ValidationTestSpec{
			Template: &runtime.RawExtension{Raw: []byte(dcgmDiagTestJob)},
			Timeout:  &metav1.Duration{Duration: 5 * time.Minute},
		},
	}
}

// incidentMatch matches the failures for which expression is true.
func incidentMatch(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: expression}}}
}
