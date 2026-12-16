package ruleset

import (
	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The rule sets of the prototype have no enabled field, so the specs of NVSentinel about disabled rule sets have no
// port.

var _ = g.Describe("Evaluate", func() {
	g.DescribeTable("returns the rule set that wins",
		func(ruleSets []testRuleSet, want string) {
			winner, matched, err := compileRuleSets(ruleSets).Evaluate(fullInput())

			Expect(err).NotTo(HaveOccurred())
			Expect(matched).To(BeTrue())
			Expect(winner.Name).To(Equal(want))
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HigherPriority_WinsOverEarlierInConfig
		g.Entry("a higher priority wins over an earlier rule set",
			[]testRuleSet{ruleSetAll("low", 1, nodeMatches), ruleSetAll("high", 10, nodeMatches)}, "high"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/EqualPriority_FirstInConfigWins
		g.Entry("for equal priorities, the first rule set wins",
			[]testRuleSet{ruleSetAll("first", 5, nodeMatches), ruleSetAll("second", 5, nodeMatches)}, "first"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/MissedRuleSet_NextOneWins
		g.Entry("the next rule set wins after a rule set that does not match",
			[]testRuleSet{ruleSetAll("misses", 10, nodeMisses), ruleSetAll("matches", 1, nodeMatches)}, "matches"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/NegativePriority_ComesAfterDefault
		g.Entry("a negative priority comes after the default priority",
			[]testRuleSet{ruleSetAll("negative", -1, nodeMatches), ruleSetAll("default", 0, nodeMatches)}, "default"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/HealthEventAndNodeRules_BothRead
		g.Entry("an Incident rule and a Node rule both read their input",
			[]testRuleSet{ruleSetAll("both", 0, incidentMatches, nodeMatches)}, "both"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/ErrorAfterWinner_IsNotEvaluated
		g.Entry("a rule set after the winner is not evaluated",
			[]testRuleSet{ruleSetAll("winner", 10, nodeMatches), ruleSetAll("fails", 1, nodeFails)}, "winner"),
	)

	g.DescribeTable("matches no rule set",
		func(ruleSets []testRuleSet) {
			_, matched, err := compileRuleSets(ruleSets).Evaluate(fullInput())

			Expect(err).NotTo(HaveOccurred())
			Expect(matched).To(BeFalse())
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoRuleSets
		g.Entry("when there is no rule set", []testRuleSet(nil)),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/NoneMatch
		g.Entry("when no rule set matches",
			[]testRuleSet{ruleSetAll("misses", 0, nodeMisses), ruleSetAny("also-misses", 0, incidentMisses)}),
	)

	// A rule set that fails before the winner could have won itself, so its error stops the decision, and the default of
	// the stage does not apply either.
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorBeforeWinner_StopsTheDecision
	g.It("stops the decision at a rule set that fails before the winner", func() {
		evaluator := compileRuleSets([]testRuleSet{
			ruleSetAll("fails", 10, nodeFails),
			ruleSetAll("would-win", 1, nodeMatches),
		})

		_, matched, err := evaluator.Evaluate(fullInput())

		Expect(matched).To(BeFalse())
		expectEvaluationError(err, "fails")
		Expect(err).To(MatchError(ContainSubstring(`rule set "fails"`)))
	})

	// In one rule set, all and any give the same result whatever the order of the rules, as && and || do in CEL. A
	// false rule decides all, and a true rule decides any, also when another rule of the list fails.
	g.DescribeTable("gives all and any the result of && and || in CEL",
		func(ruleSet testRuleSet, wantMatched bool, wantErrRule string) {
			_, matched, err := compileRuleSets([]testRuleSet{ruleSet}).Evaluate(fullInput())

			Expect(matched).To(Equal(wantMatched))

			if wantErrRule != "" {
				expectEvaluationError(err, "rs")
				Expect(err).To(MatchError(ContainSubstring(`rule set "rs": ` + wantErrRule + ": ")))

				return
			}

			Expect(err).NotTo(HaveOccurred())
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_FalseThenError_DoesNotMatch
		g.Entry("all: a false rule, then a rule that fails, does not match",
			ruleSetAll("rs", 0, nodeMisses, nodeFails), false, ""),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_ErrorThenFalse_DoesNotMatch
		g.Entry("all: a rule that fails, then a false rule, does not match",
			ruleSetAll("rs", 0, nodeFails, nodeMisses), false, ""),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_TrueAndError_Fails
		g.Entry("all: a true rule and a rule that fails, fails",
			ruleSetAll("rs", 0, nodeMatches, nodeFails), false, "match.all[1]"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/All_ErrorAndTrue_Fails
		g.Entry("all: a rule that fails and a true rule, fails",
			ruleSetAll("rs", 0, nodeFails, nodeMatches), false, "match.all[0]"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_TrueThenError_Matches
		g.Entry("any: a true rule, then a rule that fails, matches",
			ruleSetAny("rs", 0, nodeMatches, nodeFails), true, ""),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_ErrorThenTrue_Matches
		g.Entry("any: a rule that fails, then a true rule, matches",
			ruleSetAny("rs", 0, nodeFails, nodeMatches), true, ""),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_FalseAndError_Fails
		g.Entry("any: a false rule and a rule that fails, fails",
			ruleSetAny("rs", 0, nodeMisses, nodeFails), false, "match.any[1]"),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_ErrorInsideMatchList/Any_EventErrorAndFalse_Fails
		g.Entry("any: an Incident rule that fails and a false rule, fails",
			ruleSetAny("rs", 0, incidentFails, incidentMisses), false, "match.any[0]"),
	)

	g.DescribeTable("names the rule that needs an input that the caller did not give",
		func(ruleSet testRuleSet, input Input) {
			_, matched, err := compileRuleSets([]testRuleSet{ruleSet}).Evaluate(input)

			Expect(matched).To(BeFalse())
			expectEvaluationError(err, "rs")
			Expect(err).To(MatchError(ErrMissingInput))
			Expect(err).To(MatchError(ContainSubstring(`rule set "rs": match.all[0]: `)))
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_MissingInput/NodeRuleWithoutNode
		g.Entry("a Node rule without the Node", ruleSetAll("rs", 0, nodeMatches), Input{Entry: testEntry()}),
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_MissingInput/EventRuleWithoutEvent
		g.Entry("an Incident rule without the failure", ruleSetAll("rs", 0, incidentMatches), Input{Node: testNode()}),
	)

	// A stage that evaluates before it reads the Node can still evaluate the rule sets that read only the failure.
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_OnlyTheInputTheRulesRead_IsRequired
	g.It("needs only the input that the rules read", func() {
		winner, matched, err := compileRuleSets([]testRuleSet{ruleSetAll("incident-only", 0, incidentMatches)}).
			Evaluate(Input{Entry: testEntry()})

		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())
		Expect(winner.Name).To(Equal("incident-only"))
	})

	// The winner is the rule set of the stage, so the stage reads its outcome.
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_WinnerKeepsOutcome
	g.It("returns the rule set of the stage, with its outcome", func() {
		ruleSet := ruleSetAll("reboot", 0, nodeMatches)
		ruleSet.Action = "REBOOT"

		winner, matched, err := compileRuleSets([]testRuleSet{ruleSet}).Evaluate(fullInput())

		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())
		Expect(winner.Action).To(Equal("REBOOT"))
	})
})

var _ = g.Describe("Compile", func() {
	// The evaluator sorts its own copy, so the configuration of the caller keeps its order.
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestCompile_DoesNotReorderTheInput
	g.It("does not reorder the rule sets of the caller", func() {
		ruleSets := []testRuleSet{ruleSetAll("low", 1, nodeMatches), ruleSetAll("high", 10, nodeMatches)}

		compileRuleSets(ruleSets)

		Expect(names(ruleSets)).To(Equal([]string{"low", "high"}))
	})

	g.DescribeTable("names the rule that does not compile",
		func(ruleSet testRuleSet, want error, contains string) {
			_, err := Compile([]testRuleSet{ruleSet})

			Expect(err).To(MatchError(want))
			Expect(err).To(MatchError(ContainSubstring(contains)))
		},
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestCompile_Errors/BadExpression
		g.Entry("an expression that does not parse", ruleSetAll("bad", 0, "node.metadata.name =="),
			ErrRuleExpression, `rule set "bad": match.all[0].expression: `),
		// The API allows Pod rules only in the LifecyclePolicies, so no stage compiles one.
		// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestCompile_Errors/BadKind
		g.Entry("a kind that no stage reads",
			testRuleSet{RuleSet: RuleSet{Name: "pod", Match: v1alpha1.Match{All: []v1alpha1.Rule{
				{Kind: v1alpha1.RuleKindPod, Expression: "true"},
			}}}},
			ErrRuleKind, `rule set "pod": match.all[0].kind: `),
	)
})

var _ = g.Describe("Names", func() {
	// NVSentinel: commons/pkg/ruleset/metrics_test.go: TestNames_Order_EnabledRuleSetsByPriorityThenConfig
	g.It("names the rule sets in the order of evaluation: by priority, then in the order of the configuration", func() {
		evaluator := compileRuleSets([]testRuleSet{
			ruleSetAll("low", 1, nodeMatches),
			ruleSetAll("high", 10, nodeMatches),
			ruleSetAll("tie", 10, nodeMisses),
		})

		Expect(evaluator.Names()).To(Equal([]string{"high", "tie", "low"}))
	})

	// NVSentinel: commons/pkg/ruleset/metrics_test.go: TestNames_NoRuleSets_Empty
	g.It("names no rule set when there is none", func() {
		Expect(compileRuleSets(nil).Names()).To(BeEmpty())
	})
})
