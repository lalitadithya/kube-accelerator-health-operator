package ruleset

import (
	"context"
	"strings"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of this file are the specs of Validate of the ruleset package of NVSentinel, which checks the TOML
// configuration of the rule sets at startup. In the prototype, the rule sets are the rules of the policies: the API
// server checks their shape with the CRDs of the chart, and the stage compiles their CEL when it starts. A
// RemediationPolicy stands for the configuration of the specs of NVSentinel, whose outcome is the remediation:
// remediate: false is the stop of NVSentinel, and the parameters of the remediation plugin go with a remediation only.
// The rule sets of the prototype have no enabled field, and no check function of a stage, so the specs of NVSentinel
// about them have no port.

var _ = g.Describe("The API server, for the rule sets of the policies", func() {
	g.DescribeTable("rejects a rule set of the wrong shape",
		func(ctx context.Context, kind string, policyRules []map[string]any, messages []string) {
			_, err := createPolicy(ctx, kind, policyRules...)

			expectInvalid(err, messages...)
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyName_ReturnsErrInvalidName
		g.Entry("an empty name", "RemediationPolicy",
			[]map[string]any{policyRule("", allOf(nodeRule("true")))},
			[]string{`spec.rules[0].name: Invalid value: ""`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/UnderscoreName_ReturnsErrInvalidName
		g.Entry("a name with an underscore", "RemediationPolicy",
			[]map[string]any{policyRule("vm_nodes", allOf(nodeRule("true")))},
			[]string{`spec.rules[0].name: Invalid value: "vm_nodes"`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DuplicateName_ReturnsErrDuplicateName
		g.Entry("a duplicate name", "RemediationPolicy",
			[]map[string]any{
				policyRule("same", allOf(nodeRule("true"))),
				policyRule("same", allOf(nodeRule("true"))),
			},
			[]string{`spec.rules[1]: Duplicate value: {"name":"same"}`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothAllAndAny_ReturnsErrMatch
		g.Entry("both all and any", "RemediationPolicy",
			[]map[string]any{policyRule("both", map[string]any{
				"all": anyList([]map[string]any{nodeRule("true")}),
				"any": anyList([]map[string]any{nodeRule("true")}),
			})},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherAllNorAny_ReturnsErrMatch
		g.Entry("neither all nor any", "RemediationPolicy",
			[]map[string]any{policyRule("no-match", map[string]any{})},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAll_ReturnsErrMatch
		g.Entry("an empty all", "RemediationPolicy",
			[]map[string]any{policyRule("empty-all", allOf())},
			[]string{"spec.rules[0].match.all in body should have at least 1 items"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAny_ReturnsErrMatch
		g.Entry("an empty any", "RemediationPolicy",
			[]map[string]any{policyRule("empty-any", anyOf())},
			[]string{"spec.rules[0].match.any in body should have at least 1 items"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BadKind_ReturnsErrRuleKind
		g.Entry("a kind that the stage does not read", "RemediationPolicy",
			[]map[string]any{policyRule("bad-kind", allOf(podRule("true")))},
			[]string{"spec.rules[0]: Invalid value: match can use only Incident and Node rules"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyExpression_ReturnsErrRuleExpression
		g.Entry("an empty expression", "RemediationPolicy",
			[]map[string]any{policyRule("empty-expression", allOf(nodeRule("")))},
			[]string{"spec.rules[0].match.all[0].expression in body should be at least 1 chars long"}),
		// The outcome of a rule of a QuarantinePolicy is its cordon, its taint and its label. A rule of a
		// RemediationPolicy always has an outcome: remediate is true when it is not set.
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		g.Entry("a rule set with no outcome", "QuarantinePolicy",
			[]map[string]any{policyRule("no-outcome", allOf(nodeRule("true")))},
			[]string{"spec.rules[0]: Invalid value: set at least one of cordon, taint and label"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothStopAndAction_ReturnsOutcomeError
		g.Entry("a stop with the parameters of a remediation", "RemediationPolicy",
			[]map[string]any{policyRule("both-fields", allOf(nodeRule("true")),
				"remediate", false, "parameters", map[string]any{"action": "REBOOT"})},
			[]string{"spec.rules[0]: Invalid value: parameters need remediate: true"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/SecondRuleSetInvalid_NamesThatRuleSet
		g.Entry("the second rule set, named by its place", "RemediationPolicy",
			[]map[string]any{
				policyRule("ok", allOf(nodeRule("true"))),
				policyRule("Bad", allOf(nodeRule("true"))),
			},
			[]string{`spec.rules[1].name: Invalid value: "Bad"`}),
		// The API server does not check the CEL of a rule: Compile reports the expression of the any list after the
		// policy is fixed.
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_BothListsSet_AlsoChecksEachList
		g.Entry("both lists, and a rule of the wrong kind in one of them", "RemediationPolicy",
			[]map[string]any{policyRule("both", map[string]any{
				"all": anyList([]map[string]any{podRule("true")}),
				"any": anyList([]map[string]any{nodeRule("1 + 1")}),
			})},
			[]string{
				"spec.rules[0].match: Invalid value: set exactly one of all and any",
				"spec.rules[0]: Invalid value: match can use only Incident and Node rules",
			}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_RuleKindAndExpression/BadKindAndEmptyExpression_ReturnsEach
		g.Entry("a rule of the wrong kind with an empty expression", "RemediationPolicy",
			[]map[string]any{policyRule("bad-rule", allOf(podRule("")))},
			[]string{
				"spec.rules[0].match.all[0].expression in body should be at least 1 chars long",
				"spec.rules[0]: Invalid value: match can use only Incident and Node rules",
			}),
		// The API server checks the CEL rules of the CRD, such as the one of the parameters, only after the schema is
		// valid, and says so: the remediate and parameters problem shows after the name and the match are fixed.
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_SeveralProblems_ReturnsEach
		g.Entry("several problems of one rule set", "RemediationPolicy",
			[]map[string]any{policyRule("BAD_NAME", nil,
				"remediate", false, "parameters", map[string]any{"action": "REBOOT"})},
			[]string{
				`spec.rules[0].name: Invalid value: "BAD_NAME"`,
				"spec.rules[0].match: Required value",
				"some validation rules were not checked because the object was invalid",
			}),
		// The rules of a DrainPolicy read only the Node, as the stop rule sets of the node-drainer of NVSentinel, which
		// its check function rejects when they read the event.
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithHealthEventRule_Rejected
		g.Entry("a drain rule set that reads the failure", "DrainPolicy",
			[]map[string]any{policyRule("hold", allOf(incidentRule("true")))},
			[]string{"spec.rules[0]: Invalid value: match can use only Node rules"}),
	)

	g.DescribeTable("accepts a rule set of the right shape, whose rules compile",
		func(ctx context.Context, rule map[string]any) {
			policy, err := createPolicy(ctx, "RemediationPolicy", rule)
			Expect(err).NotTo(HaveOccurred())

			_, err = compileRemediationRules(storedRemediationPolicy(ctx, policy))
			Expect(err).NotTo(HaveOccurred())
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/AnyAndStop_Accepted
		g.Entry("an any list and a stop", policyRule("quarantine-only", anyOf(nodeRule("true")), "remediate", false)),
		// A bare field read is typed dyn, so the check at startup cannot prove that it is a boolean, and accepts it.
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DynBooleanFieldRead_Accepted
		g.Entry("a read of a boolean field",
			policyRule("unschedulable", allOf(nodeRule("node.spec.unschedulable")), "remediate", false)),
	)

	// NVSentinel parity: an empty outcome of a remediation is an error. In the prototype, the CRD makes remediate true
	// when it is not set, so a rule set with no outcome remediates.
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherStopNorAction_ReturnsOutcomeError
	g.It("makes a rule set of a RemediationPolicy with no outcome remediate", func(ctx context.Context) {
		policy, err := createPolicy(ctx, "RemediationPolicy", policyRule("neither-field", allOf(nodeRule("true"))))
		Expect(err).NotTo(HaveOccurred())

		stored := storedRemediationPolicy(ctx, policy)
		Expect(stored.Spec.Rules).To(HaveLen(1))
		Expect(stored.Spec.Rules[0].Remediate).To(HaveValue(BeTrue()))
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_AcceptedRuleSet_KeepsDecodedFields
	g.It("keeps the fields of an accepted rule set", func(ctx context.Context) {
		policy, err := createPolicy(ctx, "RemediationPolicy", policyRule("vm-gpu", allOf(
			nodeRule(`"example.com/platform" in node.metadata.labels && `+
				`node.metadata.labels["example.com/platform"] == "vm"`),
			incidentRule(`incident.type == "DeviceFailed"`),
		), "priority", int64(10)))
		Expect(err).NotTo(HaveOccurred())

		stored := storedRemediationPolicy(ctx, policy)
		Expect(stored.Spec.Rules).To(HaveLen(1))

		rule := stored.Spec.Rules[0]
		Expect(rule.Priority).To(Equal(int32(10)))
		Expect(rule.Match.All).To(HaveLen(2))
		Expect(rule.Match.Any).To(BeNil())
		Expect(rule.Remediate).To(HaveValue(BeTrue()))

		evaluator, err := compileRemediationRules(stored)
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Names()).To(Equal([]string{v1alpha1.RuleSetName(policy.GetName(), "vm-gpu")}))
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_NameLength
	g.It("accepts a name of 63 characters, and rejects a longer one", func(ctx context.Context) {
		maxName := strings.Repeat("a", 63)
		tooLong := strings.Repeat("a", 64)

		_, err := createPolicy(ctx, "RemediationPolicy", policyRule(maxName, allOf(nodeRule("true"))))
		Expect(err).NotTo(HaveOccurred())

		_, err = createPolicy(ctx, "RemediationPolicy", policyRule(tooLong, allOf(nodeRule("true"))))
		expectInvalid(err, "spec.rules[0].name: Too long: may not be more than 63 bytes")
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithNodeRule_Accepted
	g.It("accepts a drain rule set that reads the Node", func(ctx context.Context) {
		_, err := createPolicy(ctx, "DrainPolicy", policyRule("hold", allOf(nodeRule("true"))))
		Expect(err).NotTo(HaveOccurred())
	})
})

var _ = g.Describe("Compile, for the rule sets that the API server accepted", func() {
	// The API server does not check the CEL of the rules: it accepts the policy, and the stage does not start.
	g.DescribeTable("rejects a rule whose expression is not a boolean CEL expression of its variable",
		func(ctx context.Context, rule map[string]any, contains string) {
			policy, err := createPolicy(ctx, "RemediationPolicy", policyRule("rs", allOf(rule)))
			Expect(err).NotTo(HaveOccurred())

			_, err = compileRemediationRules(storedRemediationPolicy(ctx, policy))
			Expect(err).To(MatchError(ErrRuleExpression))
			Expect(err).To(MatchError(ContainSubstring(contains)))
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/UnparseableExpression_ReturnsErrRuleExpression
		g.Entry("an expression that does not parse", incidentRule("incident.type =="), "failed to parse"),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NonBooleanExpression_ReturnsErrRuleExpression
		g.Entry("an expression that does not return a boolean", nodeRule("1 + 1"), "boolean"),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NodeRuleReadsEvent_ReturnsErrRuleExpression
		g.Entry("a Node rule that reads the failure", nodeRule(`incident.type == "DeviceFailed"`), "incident"),
	)

	// A rule of a kind that no stage reads is not compiled, so its expression is not checked.
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_RuleKindAndExpression/BadKindWithExpression_SkipsCEL
	g.It("does not check the expression of a rule of a kind that no stage reads", func() {
		_, err := Compile([]testRuleSet{{RuleSet: RuleSet{Name: "bad-rule", Match: v1alpha1.Match{All: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindPod, Expression: "1 + 1"},
		}}}}})

		Expect(err).To(MatchError(ErrRuleKind))
		Expect(err).NotTo(MatchError(ErrRuleExpression))
	})

	// BUG: Compile reports only the first rule of a rule set that does not compile, where its comment says that it
	// "reports each rule that does not compile or does not return a boolean" (pkg/ruleset/evaluate.go, Compile), and
	// Validate of NVSentinel returns each. compileRules returns at the first rule that fails, and compileRuleSet at the
	// first list that fails. The API server does not check the CEL of the rules, so an operator who fixes the first rule
	// finds the next one only at the next start of the controller. Needed: compileRules and compileRuleSet join the
	// errors of every rule, as Compile joins the errors of the rule sets.
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_TwoBadRules_ReturnsEach
	g.PIt("reports each rule of a rule set that does not compile", func() {
		_, err := Compile([]testRuleSet{ruleSetAll("two", 0, "1 + 1", "node.metadata.name ==")})

		Expect(err).To(MatchError(ErrRuleExpression))
		Expect(err).To(MatchError(ContainSubstring("match.all[0]")))
		Expect(err).To(MatchError(ContainSubstring("match.all[1]")))
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_EmptyList_ReturnsNil
	g.It("accepts no rule set", func() {
		evaluator, err := Compile([]testRuleSet(nil))
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Names()).To(BeEmpty())

		evaluator, err = Compile([]testRuleSet{})
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Names()).To(BeEmpty())
	})
})
