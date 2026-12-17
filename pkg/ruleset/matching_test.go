package ruleset

import (
	"context"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of this file port the specs of the rule set evaluator of fault-quarantine. The quarantine stage evaluates
// the rules of its stage with [Evaluator.First], and applies the actions of the rule that wins. A CEL rule returns its
// result or an error, never both. So the spec of NVSentinel with a mock rule that matches and fails at once has no
// port.

var _ = g.Describe("First, for the rule sets of the quarantine stage", func() {
	// expectMatching evaluates one rule set with First, and checks whether it matches. wantErrRule is the rule that the
	// error names, or empty for no error.
	expectMatching := func(ruleSet testRuleSet, wantMatched bool, wantErrRule string) {
		winner, matched, err := first(compileRuleSets([]testRuleSet{ruleSet}), fullInput())

		Expect(matched).To(Equal(wantMatched))

		if wantMatched {
			Expect(winner.Name).To(Equal(ruleSet.Name))
		}

		if wantErrRule == "" {
			Expect(err).NotTo(HaveOccurred())

			return
		}

		// First joins the errors of the rule sets that fail. A rule set reports only the first rule that fails, but the
		// any rule set of fault-quarantine joins the errors of all its rules.
		Expect(joinedErrors(err)).To(HaveLen(1))
		expectEvaluationError(err, ruleSet.Name)
		Expect(err).To(MatchError(ContainSubstring(wantErrRule + ": ")))
	}

	g.DescribeTable("matches an any rule set when one of its rules matches",
		expectMatching,
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/One evaluator returns true
		g.Entry("one rule matches", ruleSetAny("any", 1, nodeMisses, incidentMatches, nodeMisses), true, ""),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/All evaluators return false
		g.Entry("no rule matches", ruleSetAny("any", 1, nodeMisses, incidentMisses), false, ""),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/Evaluator returns error
		g.Entry("the rule fails", ruleSetAny("any", 1, incidentFails), false, "match.any[0]"),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/Evaluator returns true despite error in others
		g.Entry("one rule matches and another rule fails", ruleSetAny("any", 1, incidentFails, nodeMatches), true, ""),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/All evaluators return error
		g.Entry("every rule fails", ruleSetAny("any", 1, incidentFails, nodeFails), false, "match.any[0]"),
	)

	g.DescribeTable("matches an all rule set when every rule matches",
		expectMatching,
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/All evaluators return true
		g.Entry("every rule matches", ruleSetAll("all", 1, incidentMatches, nodeMatches), true, ""),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/One evaluator returns false
		g.Entry("one rule does not match", ruleSetAll("all", 1, incidentMatches, nodeMisses), false, ""),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/Evaluator returns error
		g.Entry("one rule matches and another rule fails", ruleSetAll("all", 1, incidentMatches, nodeFails), false,
			"match.all[1]"),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/All evaluators return error
		g.Entry("every rule fails", ruleSetAll("all", 1, incidentFails, nodeFails), false, "match.all[0]"),
	)

	// ADR-040 of NVSentinel lets an operator keep a node out of the quarantine with a label. The rule sets of its chart
	// skip the nodes with that label, and the same Node rules work here. The node comes from the API server, as from the
	// node informer of fault-quarantine. It has the hostname label, as the test nodes of NVSentinel have the GPU label.
	g.DescribeTable("evaluates a Node rule that skips the nodes with an opt-out label",
		func(ctx context.Context, expression string, nodeLabels map[string]string, wantMatched bool) {
			node := createNode(ctx, nodeLabels)
			evaluator := compileRuleSets([]testRuleSet{{RuleSet: RuleSet{
				Name:  "skip-opted-out-nodes",
				Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: expression}}},
			}}})

			winner, matched, err := first(evaluator, Input{Entry: testEntry(), Node: node})

			Expect(err).NotTo(HaveOccurred())
			Expect(matched).To(Equal(wantMatched))

			if wantMatched {
				Expect(winner.Name).To(Equal("skip-opted-out-nodes"))
			}
		},
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label present with value true
		g.Entry("a node with the legacy label true is not skipped", legacyOptOutRule,
			map[string]string{legacyOptOutLabel: "true"}, true),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should not be skipped - label not present
		g.Entry("a node without the legacy label is not skipped",
			`!(has(node.metadata.labels) && '`+legacyOptOutLabel+`' in node.metadata.labels && `+
				`node.metadata.labels['`+legacyOptOutLabel+`'] == "false")`,
			map[string]string{}, true),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Node should be skipped - label present with value false
		g.Entry("a node with the legacy label false is skipped", legacyOptOutRule,
			map[string]string{legacyOptOutLabel: "false"}, false),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=false skips quarantine
		g.Entry("a node with managed=false is skipped", managedOptOutRule,
			map[string]string{managedLabel: "false"}, false),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed label absent — quarantine proceeds
		g.Entry("a node without the managed label is not skipped", managedOptOutRule, map[string]string{}, true),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/ADR-040 managed=true — quarantine proceeds (only 'false' opts out)
		g.Entry("a node with managed=true is not skipped: only false opts out", managedOptOutRule,
			map[string]string{managedLabel: "true"}, true),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: ADR-040 managed=false skips even if k8saas label absent
		g.Entry("the combined rule skips a node with managed=false and no legacy label", combinedOptOutRule,
			map[string]string{managedLabel: "false"}, false),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: no opt-out labels — quarantine proceeds
		g.Entry("the combined rule does not skip a node with no opt-out label", combinedOptOutRule,
			map[string]string{}, true),
		// The legacy clause skips the node by itself, so a rule without it fails this entry.
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/combined expression: legacy k8saas=false skips quarantine (backwards compat)
		g.Entry("the combined rule skips a node with the legacy label false", combinedOptOutRule,
			map[string]string{legacyOptOutLabel: "false"}, false),
	)

	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Invalid expression
	g.It("does not compile a Node rule that reads an undeclared variable", func() {
		_, err := Compile([]testRuleSet{{RuleSet: RuleSet{
			Name:  "skip-opted-out-nodes",
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindNode, Expression: "invalid.expression"}}},
		}}})

		Expect(err).To(MatchError(ErrRuleExpression))
	})
})

// The opt-out labels of the nodes of NVSentinel, and the Node rules of its chart that skip the nodes with them.
const (
	legacyOptOutLabel = "k8saas.nvidia.com/ManagedByNVSentinel"
	managedLabel      = "nvsentinel.dgxc.nvidia.com/managed"

	legacyOptOutRule = `!('` + legacyOptOutLabel + `' in node.metadata.labels && ` +
		`node.metadata.labels['` + legacyOptOutLabel + `'] == "false")`
	managedOptOutRule = `!('` + managedLabel + `' in node.metadata.labels && ` +
		`node.metadata.labels['` + managedLabel + `'] == "false")`
	combinedOptOutRule = legacyOptOutRule + ` &&
            ` + managedOptOutRule
)

var _ = g.Describe("Compile, for the rule sets of the quarantine stage", func() {
	ruleSet1 := testRuleSet{RuleSet: RuleSet{Name: "rule-set-1", Priority: 1, Match: v1alpha1.Match{Any: rules([]string{
		`incident.status == "True"`, `incident.type == "NodeFailed"`,
	})}}}
	ruleSet2 := testRuleSet{RuleSet: RuleSet{Name: "rule-set-2", Priority: 2, Match: v1alpha1.Match{All: rules([]string{
		`incident.status == "True"`,
	})}}}
	ruleSetInvalid := testRuleSet{RuleSet: RuleSet{Name: "rule-set-invalid", Priority: 3, Match: v1alpha1.Match{
		Any: []v1alpha1.Rule{{Kind: "UnknownKind", Expression: ""}},
	}}}

	// Compile returns no evaluator when a rule set does not compile. fault-quarantine returns the evaluators of the other
	// rule sets with the error, but its controller does not start either.
	g.DescribeTable("compiles every rule set, or fails",
		func(ruleSets []testRuleSet, wantNames []string, wantErr error) {
			evaluator, err := Compile(ruleSets)

			if wantErr != nil {
				Expect(err).To(MatchError(wantErr))
				Expect(joinedErrors(err)).NotTo(BeEmpty())
				Expect(evaluator).To(BeNil())

				return
			}

			Expect(err).NotTo(HaveOccurred())
			Expect(evaluator.Names()).To(Equal(wantNames))
		},
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/Valid rule sets
		g.Entry("valid rule sets", []testRuleSet{ruleSet1, ruleSet2}, []string{"rule-set-2", "rule-set-1"}, nil),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/Invalid rule set
		g.Entry("an invalid rule set", []testRuleSet{ruleSetInvalid}, []string(nil), ErrRuleKind),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/Mixed valid and invalid rule sets
		g.Entry("valid and invalid rule sets", []testRuleSet{ruleSet1, ruleSetInvalid}, []string(nil), ErrRuleKind),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/No rule sets
		g.Entry("no rule set", []testRuleSet{}, []string{}, nil),
	)

	// compileRules returns no rule when one rule does not compile. fault-quarantine returns the evaluators of the other
	// rules with the error.
	g.DescribeTable("compiles the rules of a list, or fails",
		func(listRules []v1alpha1.Rule, wantCount int, wantErr error) {
			compiled, err := compileRules("all", listRules)

			if wantErr != nil {
				Expect(err).To(MatchError(wantErr))
				Expect(compiled).To(BeNil())

				return
			}

			Expect(err).NotTo(HaveOccurred())
			Expect(compiled).To(HaveLen(wantCount))
		},
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Valid rules
		g.Entry("valid rules", []v1alpha1.Rule{validRule}, 1, nil),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Invalid rule kind
		g.Entry("an invalid rule kind", []v1alpha1.Rule{invalidKindRule}, 0, ErrRuleKind),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Invalid expression
		g.Entry("an invalid expression", []v1alpha1.Rule{invalidExpressionRule}, 0, ErrRuleExpression),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Mixed valid and invalid rules
		g.Entry("valid and invalid rules", []v1alpha1.Rule{validRule, invalidKindRule}, 0, ErrRuleKind),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/No rules
		g.Entry("no rules", []v1alpha1.Rule{}, 0, nil),
	)

	g.DescribeTable("keeps the name and the rules of a rule set",
		func(ruleSet testRuleSet, wantAll, wantAny int) {
			evaluator := compileRuleSets([]testRuleSet{ruleSet})

			Expect(evaluator.ruleSets).To(HaveLen(1))

			compiled := evaluator.ruleSets[0]
			Expect(compiled.name).To(Equal(ruleSet.Name))
			Expect(compiled.entry).To(Equal(ruleSet))
			Expect(compiled.all).To(HaveLen(wantAll))
			Expect(compiled.any).To(HaveLen(wantAny))
		},
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestNewAnyRuleSetEvaluator
		g.Entry("an any rule set", ruleSetAny("any-rule-set", 1, incidentMatches), 0, 1),
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestNewAllRuleSetEvaluator
		g.Entry("an all rule set", ruleSetAll("all-rule-set", 1, incidentMatches), 1, 0),
	)
})

var (
	validRule             = v1alpha1.Rule{Kind: v1alpha1.RuleKindIncident, Expression: `incident.status == "True"`}
	invalidKindRule       = v1alpha1.Rule{Kind: "UnknownKind", Expression: ""}
	invalidExpressionRule = v1alpha1.Rule{Kind: v1alpha1.RuleKindIncident, Expression: "invalid syntax"}
)
