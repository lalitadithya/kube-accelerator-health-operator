package evaluator

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// stopPoolExpression matches a node only when the pool label is present and has the stop value.
const stopPoolExpression = `"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`

// labelledNode returns a Node with labels, as the cache of the drainer holds it.
func labelledNode(name string, labels map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

// loadEvaluator loads the PipelinePolicies of the API server, compiles their drain sections, and returns the sections
// and their evaluator, with no pod informers.
func loadEvaluator(ctx SpecContext) (*Sections, *NodeDrainEvaluator) {
	policies, sections := loadPolicies(ctx)

	return sections, NewNodeDrainEvaluator(policies, sections, nil)
}

// compileSectionsOf loads the PipelinePolicies of the API server, and returns the error of the compile of their drain
// sections.
func compileSectionsOf(ctx SpecContext) error {
	policies, err := pipelinepolicy.Load(ctx, env.Client)
	Expect(err).NotTo(HaveOccurred())

	_, err = CompileSections(ctx, policies)

	return err
}

var _ = Describe("The drain sections of the PipelinePolicies", func() {
	DescribeTable("load a rule that reads only the Node",
		func(ctx SpecContext, match v1alpha1.Match, labels map[string]string) {
			policy := createPolicy(ctx, withPriority(stopRule("quarantine-only", match), 100))

			sections, evaluator := loadEvaluator(ctx)
			Expect(sections.NodeFields().HasNodeRule()).To(BeTrue())

			decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed),
				labelledNode("node-a", labels))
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

	// node-drainer refuses a stop rule set that reads the health event. Here a rule can read the open failures of the
	// Incident, so the API server accepts the rule, and the rule decides with the failures.
	DescribeTable("load a rule that reads the Incident, which decides with the open failures",
		func(ctx SpecContext, match v1alpha1.Match) {
			policy := createPolicy(ctx, stopRule("by-event", match))

			_, evaluator := loadEvaluator(ctx)
			node := labelledNode("node-a", nil)

			decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed), node)
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{RuleSet: v1alpha1.RuleSetName(policy.Name, "by-event"), Stopped: true}))

			decision, err = evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeDeviceFailed), node)
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{Stopped: true}), "no rule matches the failure of a GPU")
		},
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAll_ReturnsErrStopWithHealthEventRule
		Entry("in all", v1alpha1.Match{All: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindNode, Expression: "true"},
			{Kind: v1alpha1.RuleKindIncident, Expression: "incident.type == 'NodeFailed'"},
		}}),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/HealthEventInAny_ReturnsErrStopWithHealthEventRule
		Entry("in any", v1alpha1.Match{Any: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindIncident, Expression: "incident.type == 'NodeFailed'"},
		}}),
	)

	// The CRD validation replaces the checks of the TOML configuration of NVSentinel.
	DescribeTable("are refused by the API server when a rule",
		func(ctx SpecContext, rule v1alpha1.PipelineRule, want string) {
			policy := &v1alpha1.PipelinePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: uniqueName("policy")},
				Spec:       v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{rule}},
			}

			err := env.Client.Create(ctx, policy)
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "the API server must refuse the PipelinePolicy, got %v", err)
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/InvalidName_ReturnsValidationError
		Entry("has a name that is not a DNS label", stopRule("Bad_Name", nodeMatch("true")), "spec.rules[0].name"),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/ValidStopWithBadTimeout_ReturnsTimeoutError
		// NVSentinel has one timeout, deleteAfterTimeoutMinutes. Here each pod policy with the mode DeleteAfterTimeout
		// has its own timeout, of at least one minute.
		Entry("has a timeout that is too short", drainRule("bounded", nodeMatch("true"), v1alpha1.PodPolicy{
			Mode: v1alpha1.DrainModeDeleteAfterTimeout, Timeout: &metav1.Duration{Duration: 30 * time.Second},
		}), "must be at least 1m"),
		// A drain section with no pod policy cannot stop the drain: `enabled: false` stops it.
		Entry("has an enabled drain with no pod policy", drainRule("no-pod-policy", nodeMatch("true")),
			"an enabled drain sets policies, and a disabled drain sets no other field"),
	)

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/SecondRuleSetInvalid_NamesThatRuleSet
	// The API server accepts the mode EvictionRequest, which the drainer does not support yet: it does not start.
	It("fail to load when a rule cannot apply, and name the policy and the rule", func(ctx SpecContext) {
		policy := createPolicy(ctx,
			stopRule("ok", nodeMatch("true")),
			drainRule("bad", nodeMatch("true"), v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvictionRequest}),
		)

		err := compileSectionsOf(ctx)
		Expect(err).To(MatchError(ContainSubstring("rule " + v1alpha1.RuleSetName(policy.Name, "bad"))))
		Expect(err).To(MatchError(ContainSubstring(`mode "EvictionRequest" is not supported yet`)))
		Expect(err).NotTo(MatchError(ContainSubstring(v1alpha1.RuleSetName(policy.Name, "ok"))))
	})

	// The API server accepts onlyPodRequestingDevices, which the drainer does not support yet, as the podScope
	// DevicePods before it: the drainer does not start.
	It("fail to load a drain section that moves only the pods that use a device", func(ctx SpecContext) {
		rule := drainRule("devices", nodeMatch("true"), evict)
		rule.Drain.OnlyPodRequestingDevices = true
		policy := createPolicy(ctx, rule)

		err := compileSectionsOf(ctx)
		Expect(err).To(MatchError(ContainSubstring("rule " + v1alpha1.RuleSetName(policy.Name, "devices"))))
		Expect(err).To(MatchError(ContainSubstring("onlyPodRequestingDevices is not supported yet")))
	})

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/EmptyList_Loads
	// With no drain section, no rule decides the drain of a node: the drainer does not drain it, as the PipelinePolicy
	// documents.
	It("load no drain section when there is no PipelinePolicy, and then stop the drain of every node",
		func(ctx SpecContext) {
			sections, evaluator := loadEvaluator(ctx)
			Expect(sections.podPolicies).To(BeEmpty())
			Expect(sections.PodLabelKeys()).To(BeEmpty())

			decision, err := evaluator.EvaluateFault(ctx, failures(v1alpha1.IncidentTypeNodeFailed),
				labelledNode("node-a", nil))
			Expect(err).NotTo(HaveOccurred())
			Expect(decision).To(Equal(&Decision{Stopped: true}))
		})

	// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_ValidStopLoads
	// A drain section with `enabled: false` is the stop rule set of NVSentinel.
	It("load a rule whose drain section is off as a rule that stops the drain", func(ctx SpecContext) {
		policy := createPolicy(ctx, withPriority(stopRule("quarantine-only", nodeMatch("true")), 10))
		name := v1alpha1.RuleSetName(policy.Name, "quarantine-only")

		policies, sections := loadPolicies(ctx)
		Expect(sections.podPolicies).To(HaveKey(name))
		Expect(sections.podPolicies[name].policies).To(BeEmpty())

		rules := pipelinepolicy.Rules(policies, pipelinepolicy.Drain)
		Expect(rules).To(HaveLen(1))
		Expect(rules[0].Name).To(Equal(name))
		Expect(rules[0].Priority).To(Equal(int32(10)))
		Expect(rules[0].Match.All).To(Equal([]v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "true"}}))
		Expect(rules[0].Section.Enabled).To(BeFalse())

		decision, err := NewNodeDrainEvaluator(policies, sections, nil).EvaluateFault(ctx,
			failures(v1alpha1.IncidentTypeNodeFailed), labelledNode("node-a", nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(decision).To(Equal(&Decision{RuleSet: name, Stopped: true}))
	})
})
