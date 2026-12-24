package ruleset

import (
	"context"

	"github.com/onsi/ginkgo/v2"
)

// rebootParams are the parameters of a remediation with the action REBOOT.
var rebootParams = map[string]any{"action": "REBOOT"}

var _ = ginkgo.Describe("The API server, for the rules of the PipelinePolicies", func() {
	ginkgo.DescribeTable("rejects a rule of the wrong shape",
		func(ctx context.Context, policyRules []map[string]any, messages []string) {
			_, err := createPolicy(ctx, policyRules...)

			expectInvalid(err, messages...)
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/UnderscoreName_ReturnsErrInvalidName
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyName_ReturnsErrInvalidName
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/SecondRuleSetInvalid_NamesThatRuleSet
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/InvalidName_ReturnsValidationError
		ginkgo.Entry(
			"a name with an underscore",
			[]map[string]any{policyRule("vm_nodes", allOf(nodeRule("true")))},
			[]string{`spec.rules[0].name: Invalid value: "vm_nodes"`},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DuplicateName_ReturnsErrDuplicateName
		ginkgo.Entry(
			"a duplicate name",
			[]map[string]any{
				policyRule("same", allOf(nodeRule("true"))),
				policyRule("same", allOf(nodeRule("true"))),
			},
			[]string{`spec.rules[1]: Duplicate value: {"name":"same"}`},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothAllAndAny_ReturnsErrMatch
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherAllNorAny_ReturnsErrMatch
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_BothListsSet_AlsoChecksEachList
		ginkgo.Entry(
			"both all and any",
			[]map[string]any{
				policyRule("both", map[string]any{
					"all": anyList([]map[string]any{nodeRule("true")}),
					"any": anyList([]map[string]any{nodeRule("true")}),
				}),
			},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAll_ReturnsErrMatch
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/EmptyAny_ReturnsErrMatch
		ginkgo.Entry(
			"an empty all",
			[]map[string]any{policyRule("empty-all", allOf())},
			[]string{"spec.rules[0].match.all in body should have at least 1 items"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BadKind_ReturnsErrRuleKind
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_RuleKindAndExpression/BadKindAndEmptyExpression_ReturnsEach
		ginkgo.Entry(
			"a kind that the stages do not read",
			[]map[string]any{policyRule("bad-kind", allOf(podRule("true")))},
			[]string{"spec.rules[0]: Invalid value: match can use only Incident and Node rules"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		ginkgo.Entry(
			"a rule with no section",
			[]map[string]any{{"name": "no-outcome", "match": allOf(nodeRule("true"))}},
			[]string{
				"spec.rules[0]: Invalid value: set at least one of quarantine, drain, logCollection, remediation and revalidation",
			},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		ginkgo.Entry(
			"an enabled quarantine with no cordon, taint or label",
			[]map[string]any{policyRule("no-outcome", allOf(nodeRule("true")), section("quarantine", true)...)},
			[]string{
				"spec.rules[0].quarantine: Invalid value: an enabled quarantine sets at least one of cordon, taint and " +
					"label, and a disabled quarantine sets none of them",
			},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherStopNorAction_ReturnsOutcomeError
		ginkgo.Entry(
			"a section with no enabled field",
			[]map[string]any{policyRule("neither-field", allOf(nodeRule("true")), "remediation", map[string]any{})},
			[]string{"spec.rules[0].remediation.enabled: Required value"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothStopAndAction_ReturnsOutcomeError
		ginkgo.Entry(
			"a stop with the parameters of a remediation",
			[]map[string]any{
				policyRule("both-fields", allOf(nodeRule("true")), section("remediation", false, "parameters", rebootParams)...),
			},
			[]string{"spec.rules[0].remediation: Invalid value: a disabled remediation sets no other field"},
		),
		ginkgo.Entry(
			"an enabled drain with no pod policy",
			[]map[string]any{policyRule("no-pods", allOf(nodeRule("true")), section("drain", true)...)},
			[]string{
				"spec.rules[0].drain: Invalid value: an enabled drain sets policies, and a disabled drain sets no other field",
			},
		),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/ValidStopWithBadTimeout_ReturnsTimeoutError
		ginkgo.Entry(
			"a pod policy with a timeout of less than 1m",
			[]map[string]any{
				policyRule("bounded", allOf(nodeRule("true")), section("drain", true, "policies", []any{
					map[string]any{"mode": "DeleteAfterTimeout", "timeout": "30s"},
				})...),
			},
			[]string{"spec.rules[0].drain.policies: Invalid value: a timeout must be at least 1m"},
		),
		ginkgo.Entry(
			"a pod policy with the mode DeleteAfterTimeout and no timeout",
			[]map[string]any{
				policyRule("unbounded", allOf(nodeRule("true")), section("drain", true, "policies", []any{
					map[string]any{"mode": "DeleteAfterTimeout"},
				})...),
			},
			[]string{
				"spec.rules[0].drain.policies: Invalid value: set timeout with the mode DeleteAfterTimeout, and only with it",
			},
		),
		ginkgo.Entry(
			"a quarantine taint with the effect NoExecute",
			[]map[string]any{
				policyRule("no-execute", allOf(nodeRule("true")), section("quarantine", true, "taint", map[string]any{
					"key":    "example.com/fault",
					"effect": "NoExecute",
				})...),
			},
			[]string{
				"spec.rules[0].quarantine.taint: Invalid value: the effect must be NoSchedule or PreferNoSchedule: only " +
					"the drain stage moves the pods of the node",
			},
		),
	)
})
