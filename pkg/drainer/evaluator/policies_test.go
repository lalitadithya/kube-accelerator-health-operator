package evaluator

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// stopPoolExpression matches a node only when the pool label is present and has the stop value.
const stopPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`

// labelledNode returns a Node with labels, as the cache of the drainer holds it.
func labelledNode(name string, labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

// loadEvaluator loads the DrainPolicies of the API server, and returns their evaluator, with no pod informers.
func loadEvaluator(ctx SpecContext) (*Policies, *NodeDrainEvaluator) {
	policies, err := LoadPolicies(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	return policies, NewNodeDrainEvaluator(policies, nil)
}

var _ = Describe("The DrainPolicies", func() {
	DescribeTable("load a rule that reads only the Node",
		func(ctx SpecContext, match v1alpha1.Match, labels map[string]string) {
			policy := createPolicy(ctx, v1alpha1.DrainRule{Name: "quarantine-only", Priority: 100, Match: match})

			policies, evaluator := loadEvaluator(ctx)
			Expect(policies.NodeFields().HasNodeRule()).To(BeTrue())

			decision, err := evaluator.EvaluateFault(ctx, labelledNode("node-a", labels))
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{
				RuleSet: v1alpha1.RuleSetName(policy.Name, "quarantine-only"), Stopped: true,
			}))
		},
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/AllNodeRules_Accepted
		Entry("with all", nodeMatch(stopPoolExpression), map[string]string{"pool": "quarantine-only"}),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/AnyNodeRules_Accepted
		Entry("with any", v1alpha1.Match{Any: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "true"}}},
			nil),
	)

	// The checks of the TOML configuration of NVSentinel are the validation of the CRD here: the API server refuses
	// a DrainPolicy that the drainer cannot apply.
	DescribeTable("are refused by the API server when a rule",
		func(ctx SpecContext, rule v1alpha1.DrainRule, want string) {
			policy := &v1alpha1.DrainPolicy{
				ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
				Spec:       v1alpha1.DrainPolicySpec{Rules: []v1alpha1.DrainRule{rule}},
			}

			err := env.Client.Create(ctx, policy)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the API server must refuse the DrainPolicy, got %v", err)
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAll_ReturnsErrStopWithHealthEventRule
		Entry("reads the Incident in all", v1alpha1.DrainRule{Name: "by-event", Match: v1alpha1.Match{All: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindNode, Expression: "true"},
			{Kind: v1alpha1.RuleKindIncident, Expression: "true"},
		}}}, "match can use only Node rules"),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAny_ReturnsErrStopWithHealthEventRule
		Entry("reads the Incident in any", v1alpha1.DrainRule{Name: "by-event", Match: v1alpha1.Match{Any: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindIncident, Expression: "true"},
		}}}, "match can use only Node rules"),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/InvalidName_ReturnsValidationError
		Entry("has a name that is not a DNS label", v1alpha1.DrainRule{Name: "Bad_Name", Match: nodeMatch("true")},
			"spec.rules[0].name"),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/ValidStopWithBadTimeout_ReturnsTimeoutError
		// The timeout of NVSentinel is one setting, deleteAfterTimeoutMinutes. Here each pod policy with the mode
		// DeleteAfterTimeout has its own timeout, of at least one minute.
		Entry("has a timeout that is too short", v1alpha1.DrainRule{Name: "bounded", Match: nodeMatch("true"),
			PodPolicies: []v1alpha1.PodPolicy{{
				Mode: v1alpha1.DrainModeDeleteAfterTimeout, Timeout: &metav1.Duration{Duration: 30 * time.Second},
			}}}, "must be at least 1m"),
	)

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/SecondRuleSetInvalid_NamesThatRuleSet
	// The API server accepts the mode EvictionRequest, which the drainer does not support yet: it does not start.
	It("fail to load when a rule cannot apply, and name the policy and the rule", func(ctx SpecContext) {
		policy := createPolicy(ctx,
			v1alpha1.DrainRule{Name: "ok", Match: nodeMatch("true")},
			v1alpha1.DrainRule{Name: "bad", Match: nodeMatch("true"), PodPolicies: []v1alpha1.PodPolicy{
				{Mode: v1alpha1.DrainModeEvictionRequest},
			}},
		)

		_, err := LoadPolicies(ctx, env.Client)
		Expect(err).To(MatchError(ContainSubstring("DrainPolicy " + policy.Name + ": rule bad")))
		Expect(err).To(MatchError(ContainSubstring(`mode "EvictionRequest" is not supported yet`)))
		Expect(err).NotTo(MatchError(ContainSubstring("rule ok")))
	})

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/EmptyList_Loads
	// With no DrainPolicy, no rule set matches a node: the drainer does not drain it, as the DrainPolicy documents.
	It("load no rule set when there is no DrainPolicy, and then stop the drain of every node", func(ctx SpecContext) {
		policies, evaluator := loadEvaluator(ctx)
		Expect(policies.ruleSets).To(BeEmpty())
		Expect(policies.PodLabelKeys()).To(BeEmpty())

		decision, err := evaluator.EvaluateFault(ctx, labelledNode("node-a", nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(decision).To(Equal(&Decision{Stopped: true}))
	})

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_ValidStopLoads
	// A rule with no pod policy is the stop rule set of NVSentinel.
	It("load a rule with no pod policy as a rule set that stops the drain", func(ctx SpecContext) {
		policy := createPolicy(ctx, v1alpha1.DrainRule{Name: "quarantine-only", Priority: 10, Match: nodeMatch("true")})

		policies, evaluator := loadEvaluator(ctx)
		Expect(policies.ruleSets).To(HaveLen(1))

		ruleSet := policies.ruleSets[0]
		Expect(ruleSet.name).To(Equal(v1alpha1.RuleSetName(policy.Name, "quarantine-only")))
		Expect(ruleSet.Common().Priority).To(Equal(10))
		Expect(ruleSet.rule.Match.All).To(Equal([]v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "true"}}))
		Expect(ruleSet.rule.PodPolicies).To(BeEmpty())

		decision, err := evaluator.EvaluateFault(ctx, labelledNode("node-a", nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Stopped).To(BeTrue())
	})
})
