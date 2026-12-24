package ruleset

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

var _ = ginkgo.Describe("First", func() {
	ginkgo.DescribeTable("gives all and any the result of && and || in CEL",
		func(ctx ginkgo.SpecContext, ruleSet testRuleSet, wantMatched bool, wantErrRule string) {
			_, matched, err := compileRuleSets([]testRuleSet{ruleSet}).First(ctx, specStage, fullInput(), nil)

			Expect(matched).To(Equal(wantMatched))

			if wantErrRule != "" {
				expectEvaluationError(err, "rs")
				Expect(err).To(MatchError(ContainSubstring(`failed to evaluate rule set "rs": failed to evaluate ` +
					wantErrRule + ": ")))

				return
			}

			Expect(err).NotTo(HaveOccurred())
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_FalseThenError_DoesNotMatch
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_ErrorThenFalse_DoesNotMatch
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/One evaluator returns false
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestNewAllRuleSetEvaluator
		ginkgo.Entry(
			"all: a false rule, then a rule that fails, does not match",
			ruleSetAll("rs", 0, nodeMisses, nodeFails),
			false,
			"",
		),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_TrueAndError_Fails
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_ErrorAndTrue_Fails
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/Evaluator returns error
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAllRuleSetEvaluator_Evaluate/All evaluators return error
		ginkgo.Entry(
			"all: a true rule and a rule that fails, fails",
			ruleSetAll("rs", 0, nodeMatches, nodeFails),
			false,
			"match.all[1]",
		),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_TrueThenError_Matches
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_ErrorThenTrue_Matches
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/One evaluator returns true
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/Evaluator returns true despite error in others
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestNewAnyRuleSetEvaluator
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestValidateRuleSets/AnyNodeRules_Accepted
		ginkgo.Entry(
			"any: a true rule, then a rule that fails, matches",
			ruleSetAny("rs", 0, nodeMatches, nodeFails),
			true,
			"",
		),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_FalseAndError_Fails
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_EventErrorAndFalse_Fails
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/Evaluator returns error
		// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestAnyRuleSetEvaluator_Evaluate/All evaluators return error
		ginkgo.Entry(
			"any: a false rule and a rule that fails, fails",
			ruleSetAny("rs", 0, nodeMisses, nodeFails),
			false,
			"match.any[1]",
		),
	)
})

// One incident can make a rule set match only when one incident can make the rules of the rule set match together.
var _ = ginkgo.Describe("Reading", func() {
	const (
		reasonA = "incident.impact.exists(i, i.reason == 'A')"
		reasonB = "incident.impact.exists(i, i.reason == 'B')"
	)

	ginkgo.DescribeTable("tells what the rules of a rule set read of an entry together",
		func(ctx ginkgo.SpecContext, ruleSet testRuleSet, want celrule.Reading) {
			var got celrule.Reading

			recordReading := func(_ testRuleSet, reading celrule.Reading) bool {
				got = reading

				return false
			}

			_, _, err := compileRuleSets([]testRuleSet{ruleSet}).Matching(ctx, specStage, Input{}, recordReading)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(want))
		},
		ginkgo.Entry("all: two reasons", ruleSetAll("two-reasons", 0, reasonA, reasonB), celrule.ReadsAggregate),
		ginkgo.Entry("any: two reasons", ruleSetAny("one-of-two-reasons", 0, reasonA, reasonB), celrule.ReadsOneIncident),
	)
})
