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

// The rules of the policy, which the conditions of an Incident name. Each rule has the section of one stage, as the
// rules of the earlier policies of each stage.
const (
	basicMatchRule       = "basic-match-rule"
	gpuFatalErrorRule    = "gpu-fatal-error"
	allModesRule         = "all-modes"
	failedNodesRule      = "failed-nodes"
	postRebootValidation = "post-reboot-validation"
	releaseRule          = "release"
)

// The prefixes of the names of the namespaces of the pods of the tests, one for each mode of nd-all-modes.yaml of
// NVSentinel. The drain rule selects the namespaces with the patterns `<prefix>-*`.
const (
	immediatePrefix       = "e2e-pipeline-immediate"
	allowCompletionPrefix = "e2e-pipeline-allowcompletion"
	deleteTimeoutPrefix   = "e2e-pipeline-delete-timeout"
)

// deleteAfterTimeout is the timeout of the pod policy DeleteAfterTimeout: deleteAfterTimeoutMinutes of
// nd-all-modes.yaml.
const deleteAfterTimeout = time.Minute

// dcgmDiagTest is the ValidationTest that a node passes after the reboot, as in the validation rule set of
// basic-matching-configmap.yaml.
const dcgmDiagTest = "dcgm-diag-test"

// failedTypes matches each failure of a node or of a device. The incidents of the tests are critical, so they fail
// the node or the device, as the fatal health events of NVSentinel.
const failedTypes = "incident.type in ['NodeFailed', 'DeviceFailed']"

// aggregatedNodeHealthTaint is the taint of basic-matching-configmap.yaml.
var aggregatedNodeHealthTaint = corev1.Taint{
	Key: "AggregatedNodeHealth", Value: "False", Effect: corev1.TaintEffectNoSchedule,
}

// smokePolicies are the policies of the smoke tests: basic-matching-configmap.yaml and nd-all-modes.yaml of NVSentinel.
func smokePolicies() []client.Object {
	return []client.Object{pipelinePolicy(basicMatchQuarantine()), dcgmDiagTestPolicy()}
}

// defaultPolicies are the policies of the fault management tests: the configuration of fault-quarantine and of
// fault-remediation in the Tilt environment of NVSentinel, and nd-all-modes.yaml.
func defaultPolicies() []client.Object {
	return []client.Object{pipelinePolicy(gpuFatalErrorQuarantine()), dcgmDiagTestPolicy()}
}

// pipelinePolicy returns the PipelinePolicy of the suite, with the quarantine rule, and the rules of the drain, of the
// remediation and of the revalidation. For equal priorities, the first rule wins: postRebootRevalidation comes before
// releaseRevalidation.
func pipelinePolicy(quarantine v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{
			quarantine, allModesDrain(), failedNodesRemediation(), postRebootRevalidation(), releaseRevalidation(),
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

// gpuFatalErrorQuarantine is the GPU fatal error ruleset of fault-quarantine in the Tilt environment of NVSentinel. It
// only cordons a node for each failure.
func gpuFatalErrorQuarantine() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:       gpuFatalErrorRule,
		Match:      incidentMatch(failedTypes),
		Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}},
	}
}

// allModesDrain is the drain rule of nd-all-modes.yaml: each namespace of the tests has its own mode. The drain does
// not wait for the pods of the other namespaces, as for the system namespaces of NVSentinel.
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

// failedNodesRemediation is the remediation rule of the suite. It remediates each failure, as fault-remediation in the
// Tilt environment of NVSentinel. A remediation plugin refuses an action that it does not support.
func failedNodesRemediation() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:        failedNodesRule,
		Match:       incidentMatch(failedTypes),
		Remediation: &v1alpha1.RemediationSection{Enabled: true},
	}
}

// postRebootRevalidation is the validation rule set of basic-matching-configmap.yaml: a node that a failure reboots
// passes dcgmDiagTest. The failures of the other recovery actions get the rule releaseRevalidation.
func postRebootRevalidation() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name: postRebootValidation,
		Match: incidentMatch("incident.type == 'NodeFailed' && incident.impact.exists(i, " +
			"i.recoveryLadder != null && i.recoveryLadder.exists(s, s.action == 'REBOOT'))"),
		Revalidation: &v1alpha1.RevalidationSection{
			Enabled: true,
			Tests:   []v1alpha1.ValidationTestReference{{Name: dcgmDiagTest}},
		},
	}
}

// releaseRevalidation turns the revalidation on with no test for each failure. After a remediation that succeeded, the
// node passes at once, as the node of a failure with no validation rule set of NVSentinel. After a remediation that
// failed, the quarantine holds the node.
func releaseRevalidation() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:         releaseRule,
		Match:        incidentMatch(failedTypes),
		Revalidation: &v1alpha1.RevalidationSection{Enabled: true},
	}
}

// dcgmDiagTestJob is the template of dcgmDiagTestPolicy. The Job runs the pause image, which each node of kind has.
// The command `/pause -v` writes the version of pause and exits 0, so the test passes.
const dcgmDiagTestJob = `{"apiVersion": "batch/v1", "kind": "Job", "spec": {"template": {"spec": {"containers": [` +
	`{"name": "test", "image": "` + framework.PauseImage + `", "command": ["/pause", "-v"]}]}}}}`

// dcgmDiagTestPolicy is a simulated dcgmDiagTest that passes at once, as examples/validationtest-simulated.yaml. On a
// KWOK node, KWOK completes the Job at once.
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
