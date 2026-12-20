package ruleset

import (
	"context"
	"slices"
	"strings"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The sections and the matches of the rules of the specs.
var (
	// remediate is an enabled remediation section.
	remediate = section("remediation", true)
	// stopRemediate is a disabled remediation section.
	stopRemediate = section("remediation", false)
	// evictAll is a pod policy that evicts each pod.
	evictAll = map[string]any{"mode": "Evict"}
	// dcgmDiagTest is a reference to the test dcgm-diag-test.
	dcgmDiagTest = map[string]any{"name": "dcgm-diag-test"}
	// rebootParams are the parameters of a remediation with the action REBOOT.
	rebootParams = map[string]any{"action": "REBOOT"}
	// everySection is a section of each stage.
	everySection = slices.Concat(section("quarantine", true, "cordon", map[string]any{}),
		section("drain", true, "policies", []any{evictAll}), section("remediation", true, "parameters", rebootParams),
		section("revalidation", true, "tests", []any{dcgmDiagTest}))
	// incidentAndNode is a match of a Node rule and an Incident rule.
	incidentAndNode = allOf(nodeRule(`"example.com/vm" in node.metadata.labels`),
		incidentRule(`incident.type == "DeviceFailed"`))
)

var _ = g.Describe("The API server, for the rules of the PipelinePolicies", func() {
	g.DescribeTable("rejects a rule of the wrong shape",
		func(ctx context.Context, policyRules []map[string]any, messages []string) {
			_, err := createPolicy(ctx, policyRules...)

			expectInvalid(err, messages...)
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyName_ReturnsErrInvalidName
		g.Entry("an empty name",
			[]map[string]any{policyRule("", allOf(nodeRule("true")))},
			[]string{`spec.rules[0].name: Invalid value: ""`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/UnderscoreName_ReturnsErrInvalidName
		g.Entry("a name with an underscore",
			[]map[string]any{policyRule("vm_nodes", allOf(nodeRule("true")))},
			[]string{`spec.rules[0].name: Invalid value: "vm_nodes"`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DuplicateName_ReturnsErrDuplicateName
		g.Entry("a duplicate name",
			[]map[string]any{
				policyRule("same", allOf(nodeRule("true"))),
				policyRule("same", allOf(nodeRule("true"))),
			},
			[]string{`spec.rules[1]: Duplicate value: {"name":"same"}`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothAllAndAny_ReturnsErrMatch
		g.Entry("both all and any",
			[]map[string]any{policyRule("both", map[string]any{
				"all": anyList([]map[string]any{nodeRule("true")}),
				"any": anyList([]map[string]any{nodeRule("true")}),
			})},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherAllNorAny_ReturnsErrMatch
		g.Entry("neither all nor any",
			[]map[string]any{policyRule("no-match", map[string]any{})},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAll_ReturnsErrMatch
		g.Entry("an empty all",
			[]map[string]any{policyRule("empty-all", allOf())},
			[]string{"spec.rules[0].match.all in body should have at least 1 items"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAny_ReturnsErrMatch
		g.Entry("an empty any",
			[]map[string]any{policyRule("empty-any", anyOf())},
			[]string{"spec.rules[0].match.any in body should have at least 1 items"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BadKind_ReturnsErrRuleKind
		g.Entry("a kind that the stages do not read",
			[]map[string]any{policyRule("bad-kind", allOf(podRule("true")))},
			[]string{"spec.rules[0]: Invalid value: match can use only Incident and Node rules"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyExpression_ReturnsErrRuleExpression
		g.Entry("an empty expression",
			[]map[string]any{policyRule("empty-expression", allOf(nodeRule("")))},
			[]string{"spec.rules[0].match.all[0].expression in body should be at least 1 chars long"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		g.Entry("a rule with no section",
			[]map[string]any{{"name": "no-outcome", "match": allOf(nodeRule("true"))}},
			[]string{"spec.rules[0]: Invalid value: set at least one of quarantine, drain, remediation and " +
				"revalidation"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		g.Entry("an enabled quarantine with no cordon, taint or label",
			[]map[string]any{policyRule("no-outcome", allOf(nodeRule("true")), section("quarantine", true)...)},
			[]string{"spec.rules[0].quarantine: Invalid value: an enabled quarantine sets at least one of cordon, " +
				"taint and label, and a disabled quarantine sets none of them"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherStopNorAction_ReturnsOutcomeError
		g.Entry("a section with no enabled field",
			[]map[string]any{policyRule("neither-field", allOf(nodeRule("true")), "remediation", map[string]any{})},
			[]string{"spec.rules[0].remediation.enabled: Required value"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothStopAndAction_ReturnsOutcomeError
		g.Entry("a stop with the parameters of a remediation",
			[]map[string]any{policyRule("both-fields", allOf(nodeRule("true")),
				section("remediation", false, "parameters", rebootParams)...)},
			[]string{"spec.rules[0].remediation: Invalid value: a disabled remediation sets no other field"}),
		g.Entry("a disabled quarantine with a cordon",
			[]map[string]any{policyRule("both-fields", allOf(nodeRule("true")),
				section("quarantine", false, "cordon", map[string]any{})...)},
			[]string{"spec.rules[0].quarantine: Invalid value: an enabled quarantine sets at least one of cordon, " +
				"taint and label, and a disabled quarantine sets none of them"}),
		g.Entry("an enabled drain with no pod policy",
			[]map[string]any{policyRule("no-pods", allOf(nodeRule("true")), section("drain", true)...)},
			[]string{"spec.rules[0].drain: Invalid value: an enabled drain sets policies, and a disabled drain sets " +
				"no other field"}),
		g.Entry("a disabled drain with a pod policy",
			[]map[string]any{policyRule("both-fields", allOf(nodeRule("true")),
				section("drain", false, "policies", []any{evictAll})...)},
			[]string{"spec.rules[0].drain: Invalid value: an enabled drain sets policies, and a disabled drain sets " +
				"no other field"}),
		g.Entry("a disabled revalidation with a test",
			[]map[string]any{policyRule("both-fields", allOf(nodeRule("true")),
				section("revalidation", false, "tests", []any{dcgmDiagTest})...)},
			[]string{"spec.rules[0].revalidation: Invalid value: a disabled revalidation names no test"}),
		g.Entry("a quarantine taint with the effect NoExecute",
			[]map[string]any{policyRule("no-execute", allOf(nodeRule("true")), section("quarantine", true, "taint",
				map[string]any{"key": "example.com/fault", "effect": "NoExecute"})...)},
			[]string{"spec.rules[0].quarantine.taint: Invalid value: the effect must be NoSchedule or " +
				"PreferNoSchedule: only the drain stage moves the pods of the node"}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/SecondRuleSetInvalid_NamesThatRuleSet
		g.Entry("the second rule, named by its place",
			[]map[string]any{
				policyRule("ok", allOf(nodeRule("true"))),
				policyRule("Bad", allOf(nodeRule("true"))),
			},
			[]string{`spec.rules[1].name: Invalid value: "Bad"`}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_BothListsSet_AlsoChecksEachList
		g.Entry("both lists, and a rule of the wrong kind in one of them",
			[]map[string]any{policyRule("both", map[string]any{
				"all": anyList([]map[string]any{podRule("true")}),
				"any": anyList([]map[string]any{nodeRule("1 + 1")}),
			})},
			[]string{
				"spec.rules[0].match: Invalid value: set exactly one of all and any",
				"spec.rules[0]: Invalid value: match can use only Incident and Node rules",
			}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_RuleKindAndExpression/BadKindAndEmptyExpression_ReturnsEach
		g.Entry("a rule of the wrong kind with an empty expression",
			[]map[string]any{policyRule("bad-rule", allOf(podRule("")))},
			[]string{
				"spec.rules[0].match.all[0].expression in body should be at least 1 chars long",
				"spec.rules[0]: Invalid value: match can use only Incident and Node rules",
			}),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_SeveralProblems_ReturnsEach
		g.Entry("several problems of one rule",
			[]map[string]any{policyRule("BAD_NAME", nil,
				section("remediation", false, "parameters", rebootParams)...)},
			[]string{
				`spec.rules[0].name: Invalid value: "BAD_NAME"`,
				"spec.rules[0].match: Required value",
				"some validation rules were not checked because the object was invalid",
			}),
	)

	g.DescribeTable("accepts a rule of the right shape, whose rules compile",
		func(ctx context.Context, rule map[string]any) {
			policy, err := createPolicy(ctx, rule)
			Expect(err).NotTo(HaveOccurred())

			_, err = compilePolicyRules(storedPolicy(ctx, policy))
			Expect(err).NotTo(HaveOccurred())
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/AnyAndStop_Accepted
		g.Entry("an any list and a stop", policyRule("quarantine-only", anyOf(nodeRule("true")), stopRemediate...)),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DynBooleanFieldRead_Accepted
		g.Entry("a read of a boolean field",
			policyRule("unschedulable", allOf(nodeRule("node.spec.unschedulable")), stopRemediate...)),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithHealthEventRule_Rejected
		g.Entry("a drain stop that reads the failure",
			policyRule("hold", allOf(incidentRule("true")), section("drain", false)...)),
		g.Entry("a rule with the section of each stage", policyRule("every-section", incidentAndNode,
			everySection...)),
		g.Entry("an enabled revalidation with no test, which passes the node with no validation",
			policyRule("no-tests", allOf(nodeRule("true")), section("revalidation", true)...)),
	)

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_AcceptedRuleSet_KeepsDecodedFields
	g.It("keeps the fields of an accepted rule", func(ctx context.Context) {
		policy, err := createPolicy(ctx, policyRule("vm-gpu", allOf(
			nodeRule(`"example.com/platform" in node.metadata.labels && `+
				`node.metadata.labels["example.com/platform"] == "vm"`),
			incidentRule(`incident.type == "DeviceFailed"`),
		), append([]any{"priority", int64(10)}, remediate...)...))
		Expect(err).NotTo(HaveOccurred())

		stored := storedPolicy(ctx, policy)
		Expect(stored.Spec.Rules).To(HaveLen(1))

		rule := stored.Spec.Rules[0]
		Expect(rule.Priority).To(Equal(int32(10)))
		Expect(rule.Match.All).To(HaveLen(2))
		Expect(rule.Match.Any).To(BeNil())
		Expect(rule.Remediation).To(Equal(&v1alpha1.RemediationSection{Enabled: true}))
		Expect(rule.Quarantine).To(BeNil())

		evaluator, err := compilePolicyRules(stored)
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Names()).To(Equal([]string{v1alpha1.RuleSetName(policy.GetName(), "vm-gpu")}))
	})

	g.It("keeps the empty cordon of a quarantine, and the sections of each stage", func(ctx context.Context) {
		policy, err := createPolicy(ctx, policyRule("every-section", incidentAndNode, everySection...))
		Expect(err).NotTo(HaveOccurred())

		rule := storedPolicy(ctx, policy).Spec.Rules[0]
		Expect(rule.Quarantine).To(Equal(&v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}))
		Expect(rule.Drain).To(Equal(&v1alpha1.DrainSection{Enabled: true,
			Policies: []v1alpha1.PodPolicy{{Mode: v1alpha1.DrainModeEvict}}}))
		Expect(rule.Remediation).To(Equal(&v1alpha1.RemediationSection{Enabled: true,
			Parameters: map[string]string{"action": "REBOOT"}}))
		Expect(rule.Revalidation).To(Equal(&v1alpha1.RevalidationSection{Enabled: true,
			Tests: []v1alpha1.ValidationTestReference{{Name: "dcgm-diag-test"}}}))
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_NameLength
	g.It("accepts a name of 63 characters, and rejects a longer one", func(ctx context.Context) {
		maxName := strings.Repeat("a", 63)
		tooLong := strings.Repeat("a", 64)

		_, err := createPolicy(ctx, policyRule(maxName, allOf(nodeRule("true"))))
		Expect(err).NotTo(HaveOccurred())

		_, err = createPolicy(ctx, policyRule(tooLong, allOf(nodeRule("true"))))
		expectInvalid(err, "spec.rules[0].name: Too long: may not be more than 63 bytes")
	})

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_Check_SeesWholeRuleSet/StopWithNodeRule_Accepted
	g.It("accepts a drain stop that reads the Node", func(ctx context.Context) {
		_, err := createPolicy(ctx, policyRule("hold", allOf(nodeRule("true")), section("drain", false)...))
		Expect(err).NotTo(HaveOccurred())
	})
})

var _ = g.Describe("Compile, for the rules that the API server accepted", func() {
	g.DescribeTable("rejects a rule whose expression is not a boolean CEL expression of its variable",
		func(ctx context.Context, rule map[string]any, contains string) {
			policy, err := createPolicy(ctx, policyRule("rs", allOf(rule)))
			Expect(err).NotTo(HaveOccurred())

			_, err = compilePolicyRules(storedPolicy(ctx, policy))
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

	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_RuleKindAndExpression/BadKindWithExpression_SkipsCEL
	g.It("does not check the expression of a rule of a kind that no stage reads", func() {
		_, err := Compile([]testRuleSet{{RuleSet: RuleSet{Name: "bad-rule", Match: v1alpha1.Match{All: []v1alpha1.Rule{
			{Kind: v1alpha1.RuleKindPod, Expression: "1 + 1"},
		}}}}})

		Expect(err).To(MatchError(ErrRuleKind))
		Expect(err).NotTo(MatchError(ErrRuleExpression))
	})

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
