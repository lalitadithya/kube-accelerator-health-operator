package pipelinepolicy

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The expressions of the rules of the specs.
const (
	// anyEntry matches each entry.
	anyEntry = "true"
	// failsToEvaluate reads an impact that the entries of the specs do not have.
	failsToEvaluate = "incident.impact[3].entity.kind == 'GPU'"
)

var _ = Describe("Load", func() {
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestCompile_DoesNotReorderTheInput
	// NVSentinel: commons/pkg/ruleset/metrics_test.go: TestNames_Order_EnabledRuleSetsByPriorityThenConfig
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/Valid rule sets
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Valid rules
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate_AcceptedRuleSet_KeepsDecodedFields
	It("reads the rules of all the PipelinePolicies, in the order of the policy names and of the rules",
		func(ctx context.Context) {
			policyB := createPolicy(
				ctx,
				uniqueName("b"),
				withRemediation(rule("first", 0, anyEntry), true),
				withRemediation(rule("second", 0, anyEntry), true),
			)
			policyA := createPolicy(ctx, uniqueName("a"), withRemediation(rule("only", 0, anyEntry), true))

			rules := Rules(load(ctx), Remediation)

			Expect(names(rules)).To(Equal([]string{
				incidentv1alpha1.RuleName(policyA, "only"),
				incidentv1alpha1.RuleName(policyB, "first"),
				incidentv1alpha1.RuleName(policyB, "second"),
			}))
		})
})

var _ = Describe("Decide", func() {
	nodeEntry := entryOf(incidentv1alpha1.IncidentTypeNodeFailed)

	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/EqualPriority_FirstInConfigWins
	It("for equal priorities, takes the first rule of the policy", func(ctx context.Context) {
		policy := createPolicy(
			ctx,
			uniqueName("gpu"),
			withDrain(rule("first", 5, anyEntry), true),
			withDrain(rule("second", 5, anyEntry), true),
		)

		decision, err := Decide(ctx, load(ctx), Drain, nodeEntry, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(incidentv1alpha1.RuleName(policy, "first")))
		Expect(decision.Section).NotTo(BeNil())
	})

	It("for equal priorities, takes the rule of the first policy name", func(ctx context.Context) {
		createPolicy(ctx, uniqueName("b"), withDrain(rule("r", 5, anyEntry), true))
		policyA := createPolicy(ctx, uniqueName("a"), withDrain(rule("r", 5, anyEntry), true))

		decision, err := Decide(ctx, load(ctx), Drain, nodeEntry, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(incidentv1alpha1.RuleName(policyA, "r")))
	})

	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/DisabledRuleSetThatFails_IsNotEvaluated
	It("does not evaluate a rule with no section of the stage, so that rule cannot fail", func(ctx context.Context) {
		policy := createPolicy(
			ctx,
			uniqueName("gpu"),
			withQuarantine(rule("broken", 10, failsToEvaluate), true),
			withDrain(rule("drain", 1, anyEntry), true),
		)

		decision, err := Decide(ctx, load(ctx), Drain, nodeEntry, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal(incidentv1alpha1.RuleName(policy, "drain")))
	})
})
