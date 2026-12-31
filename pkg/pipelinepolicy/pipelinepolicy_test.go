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

var _ = Describe("Decide", func() {
	nodeEntry := entryOf(incidentv1alpha1.IncidentTypeNodeFailed)

	// NVSentinel: commons/pkg/ruleset/metrics_test.go: TestNames_Order_EnabledRuleSetsByPriorityThenConfig
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestInitializeRuleSetEvaluators/Valid rule sets
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Valid rules
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/EqualPriority_FirstInConfigWins
	It("for equal priorities, takes the rule of the first policy name, and in it the first rule of the policy",
		func(ctx context.Context) {
			createPolicy(ctx, uniqueName("b"), withDrain(rule("a-rule", 5, anyEntry), true))
			createPolicy(
				ctx,
				uniqueName("a"),
				withDrain(rule("c-rule", 5, anyEntry), true),
				withDrain(rule("b-rule", 5, anyEntry), true),
			)

			decision, err := Decide(ctx, load(ctx), Drain, nodeEntry, gpuNode(nil))

			Expect(err).NotTo(HaveOccurred())
			Expect(decision.Name).To(Equal("c-rule"))
			Expect(decision.Policy).NotTo(BeNil())
		})

	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_NoMatch/DisabledRuleSetThatFails_IsNotEvaluated
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/DisabledRuleSet_IsSkipped
	It("does not evaluate a rule with no policy of the stage, so that rule cannot fail", func(ctx context.Context) {
		createPolicy(
			ctx,
			uniqueName("gpu"),
			withQuarantine(rule("broken", 10, failsToEvaluate), true),
			withDrain(rule("drain", 1, anyEntry), true),
		)

		decision, err := Decide(ctx, load(ctx), Drain, nodeEntry, gpuNode(nil))

		Expect(err).NotTo(HaveOccurred())
		Expect(decision.Name).To(Equal("drain"))
	})
})
