package pipelinepolicy

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
)

// rebootParams are the parameters of a remediation with the action REBOOT.
var rebootParams = map[string]any{"action": "REBOOT"}

// cordonQuarantine is a quarantine policy that cordons the node.
var cordonQuarantine = map[string]any{"enabled": true, "cordon": map[string]any{"enabled": true}}

var _ = Describe("The API server, for the rules of the PipelinePolicies", func() {
	DescribeTable("rejects a rule of the wrong shape",
		func(ctx context.Context, policyRules []map[string]any, messages []string) {
			err := createUntypedPolicy(ctx, policyRules...)

			expectInvalid(err, messages...)
		},
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothAllAndAny_ReturnsErrMatch
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherAllNorAny_ReturnsErrMatch
		Entry(
			"both all and any",
			[]map[string]any{
				untypedRule("both", map[string]any{
					"all": anyList([]map[string]any{nodeRule("true")}),
					"any": anyList([]map[string]any{nodeRule("true")}),
				}),
			},
			[]string{"spec.rules[0].match: Invalid value: set exactly one of all and any"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BadKind_ReturnsErrRuleKind
		Entry(
			"a kind that the stages do not read",
			[]map[string]any{untypedRule("bad-kind", allOf(podRule("true")))},
			[]string{"spec.rules[0]: Invalid value: match can use only Incident and Node rules"},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/MissingOutcome_ReturnsErrMissingOutcome
		Entry(
			"a rule with no policy",
			[]map[string]any{{"name": "no-outcome", "match": allOf(nodeRule("true"))}},
			[]string{
				"spec.rules[0]: Invalid value: set at least one of quarantine, drain, logCollection, remediation and revalidation",
			},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NeitherStopNorAction_ReturnsOutcomeError
		Entry(
			"an enabled quarantine with no cordon, taint or label",
			[]map[string]any{untypedRule("no-outcome", allOf(nodeRule("true")), stagePolicy("quarantine", true)...)},
			[]string{
				"spec.rules[0].quarantine: Invalid value: an enabled quarantine sets at least one of an enabled cordon, " +
					"taint and label, and a disabled quarantine sets none of them",
			},
		),
		Entry(
			"an enabled quarantine with only a cordon that is not enabled",
			[]map[string]any{
				untypedRule("cordon-off", allOf(nodeRule("true")), stagePolicy("quarantine", true, "cordon", map[string]any{
					"enabled": false,
				})...),
			},
			[]string{
				"spec.rules[0].quarantine: Invalid value: an enabled quarantine sets at least one of an enabled cordon, " +
					"taint and label, and a disabled quarantine sets none of them",
			},
		),
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/BothStopAndAction_ReturnsOutcomeError
		Entry(
			"a stop with the parameters of a remediation",
			[]map[string]any{
				untypedRule(
					"both-fields",
					allOf(nodeRule("true")),
					stagePolicy("remediation", false, "parameters", rebootParams)...,
				),
			},
			[]string{"spec.rules[0].remediation: Invalid value: a disabled remediation sets no other field"},
		),
		Entry(
			"an enabled drain with no pod policy",
			[]map[string]any{untypedRule("no-pods", allOf(nodeRule("true")), stagePolicy("drain", true)...)},
			[]string{
				"spec.rules[0].drain: Invalid value: an enabled drain sets podPolicies, and a disabled drain sets no other field",
			},
		),
		// NVSentinel: node-drainer/pkg/config/rule_sets_test.go: TestLoadTomlConfigFromString_RuleSets/ValidStopWithBadTimeout_ReturnsTimeoutError
		Entry(
			"a pod policy with a timeout of less than 1m",
			[]map[string]any{
				untypedRule("bounded", allOf(nodeRule("true")), stagePolicy("drain", true, "podPolicies", []any{
					map[string]any{"mode": "DeleteAfterTimeout", "timeout": "30s"},
				})...),
			},
			[]string{"spec.rules[0].drain.podPolicies: Invalid value: a timeout must be at least 1m"},
		),
		Entry(
			"a pod policy with the mode DeleteAfterTimeout and no timeout",
			[]map[string]any{
				untypedRule("unbounded", allOf(nodeRule("true")), stagePolicy("drain", true, "podPolicies", []any{
					map[string]any{"mode": "DeleteAfterTimeout"},
				})...),
			},
			[]string{
				"spec.rules[0].drain.podPolicies: Invalid value: set timeout with the mode DeleteAfterTimeout, and only with it",
			},
		),
		Entry(
			"a quarantine taint with the effect NoExecute",
			[]map[string]any{
				untypedRule("no-execute", allOf(nodeRule("true")), stagePolicy("quarantine", true, "taint", map[string]any{
					"key":    "example.com/fault",
					"effect": "NoExecute",
				})...),
			},
			[]string{
				"spec.rules[0].quarantine.taint: Invalid value: the effect must be NoSchedule or PreferNoSchedule: only " +
					"the drain stage moves the pods of the node",
			},
		),
		Entry(
			"an enabled circuit breaker with no bound",
			[]map[string]any{
				untypedRule(
					"no-bound",
					allOf(nodeRule("true")),
					"quarantine", cordonQuarantine,
					"circuitBreaker", map[string]any{"enabled": true},
				),
			},
			[]string{
				"spec.rules[0].circuitBreaker: Invalid value: an enabled circuitBreaker sets at least one of " +
					"maxQuarantinedInWindow and maxQuarantined, and a disabled circuitBreaker sets neither",
			},
		),
		Entry(
			"a disabled circuit breaker with a bound",
			[]map[string]any{
				untypedRule(
					"disabled",
					allOf(nodeRule("true")),
					"quarantine", cordonQuarantine,
					"circuitBreaker", map[string]any{"enabled": false, "maxQuarantined": int64(1)},
				),
			},
			[]string{
				"spec.rules[0].circuitBreaker: Invalid value: an enabled circuitBreaker sets at least one of " +
					"maxQuarantinedInWindow and maxQuarantined, and a disabled circuitBreaker sets neither",
			},
		),
		Entry(
			"an enabled circuit breaker in a rule with no quarantine policy",
			[]map[string]any{
				untypedRule(
					"drain-only",
					allOf(nodeRule("true")),
					"drain", map[string]any{"enabled": false},
					"circuitBreaker", map[string]any{"enabled": true, "maxQuarantined": int64(1)},
				),
			},
			[]string{"spec.rules[0]: Invalid value: an enabled circuitBreaker needs an enabled quarantine in its rule"},
		),
		Entry(
			"an enabled circuit breaker in a rule whose quarantine is off",
			[]map[string]any{
				untypedRule(
					"opt-out",
					allOf(nodeRule("true")),
					"quarantine", map[string]any{"enabled": false},
					"circuitBreaker", map[string]any{"enabled": true, "maxQuarantined": int64(1)},
				),
			},
			[]string{"spec.rules[0]: Invalid value: an enabled circuitBreaker needs an enabled quarantine in its rule"},
		),
		Entry(
			"a circuit breaker with a window of more than 10m",
			[]map[string]any{
				untypedRule(
					"long-window",
					allOf(nodeRule("true")),
					"quarantine", cordonQuarantine,
					"circuitBreaker", map[string]any{
						"enabled":                true,
						"window":                 "10m1s",
						"maxQuarantinedInWindow": int64(1),
					},
				),
			},
			[]string{`spec.rules[0].circuitBreaker.window: Invalid value: "10m1s": must be from 1s to 10m`},
		),
	)
})
