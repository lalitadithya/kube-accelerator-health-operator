//go:build e2e

package pipeline

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// policyName is the name of each policy of the suite. Each kind of policy has its own names.
const policyName = "e2e-pipeline"

// The rules of the policies, which the conditions of an Incident name.
const (
	basicMatchRule       = "basic-match-rule"
	gpuFatalErrorRule    = "gpu-fatal-error"
	allModesRule         = "all-modes"
	failedNodesRule      = "failed-nodes"
	postRebootValidation = "post-reboot-validation"
)

// The prefixes of the names of the namespaces of the pods of the tests, one for each mode of nd-all-modes.yaml of
// NVSentinel. The DrainPolicy selects the namespaces with the patterns `<prefix>-*`.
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
	return []client.Object{basicMatchPolicy(), allModesPolicy(), remediationPolicy(), dcgmDiagTestPolicy()}
}

// defaultPolicies are the policies of the fault management tests: the configuration of fault-quarantine and of
// fault-remediation in the Tilt environment of NVSentinel, and nd-all-modes.yaml.
func defaultPolicies() []client.Object {
	return []client.Object{gpuFatalErrorPolicy(), allModesPolicy(), remediationPolicy(), dcgmDiagTestPolicy()}
}

// basicMatchPolicy is the QuarantinePolicy of basic-matching-configmap.yaml. Its rule cordons and taints a node for
// each failure.
func basicMatchPolicy() *v1alpha1.QuarantinePolicy {
	return quarantinePolicy(v1alpha1.QuarantineRule{
		Name:   basicMatchRule,
		Match:  incidentMatch(failedTypes),
		Cordon: true,
		Taint:  &aggregatedNodeHealthTaint,
	})
}

// gpuFatalErrorPolicy is the QuarantinePolicy of the GPU fatal error ruleset of fault-quarantine in the Tilt
// environment of NVSentinel. Its rule only cordons a node for each failure.
func gpuFatalErrorPolicy() *v1alpha1.QuarantinePolicy {
	return quarantinePolicy(v1alpha1.QuarantineRule{
		Name:   gpuFatalErrorRule,
		Match:  incidentMatch(failedTypes),
		Cordon: true,
	})
}

func quarantinePolicy(rule v1alpha1.QuarantineRule) *v1alpha1.QuarantinePolicy {
	return &v1alpha1.QuarantinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec:       v1alpha1.QuarantinePolicySpec{Rules: []v1alpha1.QuarantineRule{rule}},
	}
}

// allModesPolicy is the DrainPolicy of nd-all-modes.yaml: each namespace of the tests has its own mode. The drain does
// not wait for the pods of the other namespaces, as for the system namespaces of NVSentinel.
func allModesPolicy() *v1alpha1.DrainPolicy {
	return &v1alpha1.DrainPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: v1alpha1.DrainPolicySpec{Rules: []v1alpha1.DrainRule{{
			Name: allModesRule,
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{
				Kind:       v1alpha1.RuleKindNode,
				Expression: "true",
			}}},
			PodPolicies: []v1alpha1.PodPolicy{
				{Namespaces: []string{immediatePrefix + "-*"}, Mode: v1alpha1.DrainModeEvict},
				{Namespaces: []string{allowCompletionPrefix + "-*"}, Mode: v1alpha1.DrainModeWaitForCompletion},
				{
					Namespaces: []string{deleteTimeoutPrefix + "-*"},
					Mode:       v1alpha1.DrainModeDeleteAfterTimeout,
					Timeout:    &metav1.Duration{Duration: deleteAfterTimeout},
				},
			},
		}}},
	}
}

// remediationPolicy is the RemediationPolicy of the suite. Its first rule remediates each failure, as fault-remediation
// in the Tilt environment of NVSentinel. A remediation plugin refuses an action that it does not support. The second
// rule is the validation rule set of basic-matching-configmap.yaml: a node that a failure reboots passes dcgmDiagTest.
func remediationPolicy() *v1alpha1.RemediationPolicy {
	return &v1alpha1.RemediationPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec: v1alpha1.RemediationPolicySpec{Rules: []v1alpha1.RemediationRule{
			{Name: failedNodesRule, Match: incidentMatch(failedTypes)},
			{
				Name: postRebootValidation,
				Match: incidentMatch("incident.type == 'NodeFailed' && incident.impact.exists(i, " +
					"i.recoveryLadder != null && i.recoveryLadder.exists(s, s.action == 'REBOOT'))"),
				Tests: []v1alpha1.ValidationTestReference{{Name: dcgmDiagTest}},
			},
		}},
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
