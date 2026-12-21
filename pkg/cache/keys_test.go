package cache

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// loadPolicies creates a PipelinePolicy with rules, and returns the PipelinePolicies as the manager reads them.
func loadPolicies(ctx context.Context, rules ...v1alpha1.PipelineRule) *pipelinepolicy.Policies {
	policy := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
		Spec: v1alpha1.PipelinePolicySpec{Rules: rules}}
	Expect(env.Client.Create(ctx, policy)).To(Succeed())
	DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
	})

	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return policies
}

// matchNode returns a match of one Node rule with expression.
func matchNode(expression string) v1alpha1.Match {
	return v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}}
}

// selectorWith returns a selector of the label keys, one in matchLabels and the others in matchExpressions.
func selectorWith(label string, expressions ...string) *metav1.LabelSelector {
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{label: "x"}}
	for _, key := range expressions {
		selector.MatchExpressions = append(selector.MatchExpressions,
			metav1.LabelSelectorRequirement{Key: key, Operator: metav1.LabelSelectorOpExists})
	}

	return selector
}

var _ = Describe("The keys of the rules of the PipelinePolicies", func() {
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OverlappingPolicies_SelectsFirstMatchingMode
	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherMatch_OwnerKinds_SelectsByControllerKind
	It("give the pod labels that the selectors of the drain sections read, once each and in order",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx,
				v1alpha1.PipelineRule{Name: "a", Match: matchNode("true"), Drain: &v1alpha1.DrainSection{
					Enabled: true, Policies: []v1alpha1.PodPolicy{
						{PodSelector: selectorWith("app", "checkpoint", "disposable"),
							Mode: v1alpha1.DrainModeWaitForCompletion},
						{PodSelector: selectorWith("app", "deadline"), Mode: v1alpha1.DrainModeDeleteAfterTimeout,
							Timeout: &metav1.Duration{Duration: 10 * time.Minute}},
					}}},
				v1alpha1.PipelineRule{Name: "b", Match: matchNode("true"), Drain: &v1alpha1.DrainSection{
					Enabled: true, Policies: []v1alpha1.PodPolicy{
						{PodSelector: selectorWith("checkpoint"), OwnerKinds: []string{"StatefulSet"},
							Mode: v1alpha1.DrainModeEvict},
					}}},
			)

			Expect(PodLabelKeys(policies)).To(Equal([]string{"app", "checkpoint", "deadline", "disposable"}))
		})

	// NVSentinel: node-drainer/pkg/config/pod_policies_test.go: TestPodPolicyMatcherLabelKeys_NamespaceOnlyConfig_ReturnsNoKeys
	It("give no pod label for pod policies with no selector, an empty selector or only namespaces",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx,
				v1alpha1.PipelineRule{Name: "a", Match: matchNode("true"), Drain: &v1alpha1.DrainSection{
					Enabled: true, Policies: []v1alpha1.PodPolicy{
						{Mode: v1alpha1.DrainModeEvict},
						{PodSelector: &metav1.LabelSelector{}, Mode: v1alpha1.DrainModeEvict},
						{Namespaces: []string{"*"}, Mode: v1alpha1.DrainModeWaitForCompletion},
					}}},
			)

			Expect(PodLabelKeys(policies)).To(BeEmpty())
		})

	It("give one set of the Node keys that the Node rules of the stages read, and the label of a quarantine section",
		func(ctx SpecContext) {
			policies := loadPolicies(ctx,
				v1alpha1.PipelineRule{Name: "quarantine", Match: matchNode(`node.metadata.labels["zone"] == "a"`),
					Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{},
						Label: &v1alpha1.QuarantineLabel{Key: "example.com/quarantined", Value: "true"}}},
				v1alpha1.PipelineRule{Name: "drain", Match: matchNode(`"pool" in node.metadata.annotations`),
					Drain: &v1alpha1.DrainSection{Enabled: false}},
				v1alpha1.PipelineRule{Name: "remediation", Match: matchNode(`node.metadata.labels["rack"] == "r1"`),
					Remediation: &v1alpha1.RemediationSection{Enabled: false}},
				v1alpha1.PipelineRule{Name: "tests", Match: matchNode(`node.metadata.labels["unread"] == "u"`),
					Revalidation: &v1alpha1.RevalidationSection{Enabled: true}},
			)
			labels := map[string]string{"zone": "a", "example.com/quarantined": "true", "rack": "r1", "unread": "u",
				"other": "x"}
			annotations := map[string]string{"pool": "training", "other": "x"}

			keys := NodeKeys(policies)
			Expect(keys.HasNodeRule()).To(BeTrue())
			Expect(keys.RetainLabels(labels, nil)).To(Equal(map[string]string{"zone": "a",
				"example.com/quarantined": "true", "rack": "r1"}))
			Expect(keys.RetainAnnotations(annotations, nil)).To(Equal(map[string]string{"pool": "training"}))
		})
})
