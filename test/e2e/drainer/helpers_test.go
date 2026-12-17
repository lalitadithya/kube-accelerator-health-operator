//go:build e2e

package drainer

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// drainLabel marks the node of a spec. The drain rules of the specs match only a node with it. The cleanup of the node
// removes it.
const drainLabel = framework.TestLabelPrefix + "drain"

// The names of the policies and of the drain rule of the specs. Each Ordered container applies its own policies, as
// each test of NVSentinel applies its own ConfigMap.
const (
	policyName    = "e2e-drainer"
	drainRuleName = "drain"
)

// drainRuleSet is the name of drainRule in the status of an Incident.
var drainRuleSet = v1alpha1.RuleSetName(policyName, drainRuleName)

// policyControllers are the controllers that read the policies of the specs. Each Ordered container restarts all of
// them, so that they read only the policies of the container. The revalidation controller reads the PipelinePolicy
// too, and records the end of the validation that the release of the quarantine waits for.
var policyControllers = []string{framework.Quarantine, framework.Drainer, framework.Remediation,
	framework.Revalidation}

// failedExpression matches each failure of a node or of a device.
const failedExpression = "incident.type in ['NodeFailed', 'DeviceFailed']"

// drainerPolicy returns the PipelinePolicy of the specs with the rules.
func drainerPolicy(rules ...v1alpha1.PipelineRule) *v1alpha1.PipelinePolicy {
	return &v1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: policyName},
		Spec:       v1alpha1.PipelinePolicySpec{Rules: rules},
	}
}

// failedRule returns a rule for each failure of a node or of a device, with no section.
func failedRule() v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:  "failed-nodes",
		Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident, Expression: failedExpression}}},
	}
}

// quarantineRule returns the rule that cordons the node of each failure. A label that is not nil is also a label of
// the quarantine.
func quarantineRule(label *v1alpha1.QuarantineLabel) v1alpha1.PipelineRule {
	rule := failedRule()
	rule.Quarantine = &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}, Label: label}

	return rule
}

// withRemediation adds to rule a remediation section that remediates each failure with the first step of its
// recovery ladder.
func withRemediation(rule v1alpha1.PipelineRule) v1alpha1.PipelineRule {
	rule.Remediation = &v1alpha1.RemediationSection{Enabled: true}

	return rule
}

// remediationPolicy returns a PipelinePolicy that only remediates each failure with the first step of its recovery
// ladder. It has another name than drainerPolicy, so a spec can add it to the policy of its container.
func remediationPolicy() *v1alpha1.PipelinePolicy {
	policy := drainerPolicy(withRemediation(failedRule()))
	policy.Name = policyName + "-remediation"

	return policy
}

// drainRule returns the rule of a node with drainLabel. Its pod policies decide how the pods leave the node.
func drainRule(podPolicies ...v1alpha1.PodPolicy) v1alpha1.PipelineRule {
	return v1alpha1.PipelineRule{
		Name:  drainRuleName,
		Match: nodeLabelMatch(drainLabel, ""),
		Drain: &v1alpha1.DrainSection{Enabled: true, Policies: podPolicies},
	}
}

// nodeLabelMatch matches the nodes with the label key. A value that is not empty must also be the value of the label.
func nodeLabelMatch(key, value string) v1alpha1.Match {
	expression := fmt.Sprintf("'%s' in node.metadata.labels", key)
	if value != "" {
		expression += fmt.Sprintf(" && node.metadata.labels['%s'] == '%s'", key, value)
	}

	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// podPolicy returns a pod policy with the mode for the pods of the namespaces. With no namespace, it selects the pods
// of all the namespaces.
func podPolicy(mode v1alpha1.DrainMode, namespaces ...string) v1alpha1.PodPolicy {
	return v1alpha1.PodPolicy{Namespaces: namespaces, Mode: mode}
}

// deleteAfterTimeout returns a pod policy with the mode DeleteAfterTimeout for the pods of the namespaces.
func deleteAfterTimeout(timeout time.Duration, namespaces ...string) v1alpha1.PodPolicy {
	policy := podPolicy(v1alpha1.DrainModeDeleteAfterTimeout, namespaces...)
	policy.Timeout = &metav1.Duration{Duration: timeout}

	return policy
}

// selectNode returns a clean node of the pool from framework.SelectNode, and adds drainLabel to the node.
func selectNode(ctx context.Context, pool framework.Pool) string {
	GinkgoHelper()

	node := f.SelectNode(ctx, pool)
	Expect(f.SetNodeLabels(ctx, node, map[string]string{drainLabel: "true"})).To(Succeed())

	return node
}

// drainOf returns the drain section of the Incident of the node.
func drainOf(ctx context.Context, node string) *v1alpha1.DrainStatus {
	GinkgoHelper()

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(incident.Status.Drain).NotTo(BeNil(), "the Incident %s has no drain section", node)

	return incident.Status.Drain
}

// expectPodsRunning checks that each pod is Running, with no deletion, as assertRunning of NVSentinel.
func expectPodsRunning(ctx context.Context, namespace string, names ...string) {
	GinkgoHelper()

	for _, name := range names {
		pod, err := f.GetPod(ctx, namespace, name)
		Expect(err).NotTo(HaveOccurred())
		Expect(pod.DeletionTimestamp).To(BeNil(), "the pod %s/%s has a deletion timestamp", namespace, name)
		Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), "the phase of the pod %s/%s", namespace, name)
	}
}

// consistentlyPodsStay checks for the duration that each pod of each namespace exists with no deletion. It is
// framework.ConsistentlyPodsExist for more than one namespace, and for a duration other than NeverTimeout.
func consistentlyPodsStay(ctx context.Context, duration time.Duration, pods map[string][]string) {
	GinkgoHelper()

	Consistently(ctx, func(g Gomega) {
		for namespace, names := range pods {
			for _, name := range names {
				pod, err := f.GetPod(ctx, namespace, name)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pod.DeletionTimestamp).To(BeNil(), "the pod %s/%s has a deletion timestamp", namespace, name)
			}
		}
	}).WithTimeout(duration).WithPolling(framework.Interval).Should(Succeed())
}

// completePod sets the phase of the pod to Succeeded. KWOK does not run the container, so the spec ends the workload.
func completePod(ctx context.Context, namespace, name string) {
	GinkgoHelper()

	Expect(retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		pod, err := f.GetPod(ctx, namespace, name)
		if err != nil {
			return err
		}

		pod.Status.Phase = corev1.PodSucceeded

		return f.Client.Status().Update(ctx, pod)
	})).To(Succeed())
}
