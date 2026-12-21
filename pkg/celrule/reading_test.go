package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The rules that more than one spec reads.
const (
	// twoImpacts is a rule that matches a failure of two or more GPUs: it needs two incidents.
	twoImpacts = "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"
	// nodeA is a rule that matches a failure whose selector selects the node node-a.
	nodeA = "incident.selector.match == 'node-a'"
)

// mustIncidentRule compiles an Incident rule, and fails the spec when it does not compile.
func mustIncidentRule(expression string) *IncidentRule {
	GinkgoHelper()

	rule, err := NewIncidentRule(expression)
	Expect(err).NotTo(HaveOccurred())

	return rule
}

var _ = Describe("IncidentRule.Reading", func() {
	DescribeTable("tells what the rule reads of a failure",
		func(expression string, want Reading) {
			Expect(mustIncidentRule(expression).Reading()).To(Equal(want))
		},
		Entry("a constant", "true", ReadsType),
		Entry("the type", "incident.type in ['NodeFailed', 'DeviceFailed']", ReadsType),
		Entry("the selector, and a function of the type",
			"incident.selector.match == 'node-a' && incident.type.startsWith('Node')", ReadsType),
		Entry("one reason of an impact", "incident.impact.exists(i, i.reason == 'GpuXidError')", ReadsOneIncident),
		Entry("the type, the entity and one reason",
			"incident.type == 'DeviceFailed' && incident.impact.exists(i, i.entity.kind == 'gpu' && "+
				"i.reason == 'GpuXidError')", ReadsOneIncident),
		Entry("one of two reasons", "incident.impact.exists(i, i.reason == 'A' || i.reason == 'B')",
			ReadsOneIncident),
		Entry("a condition on one reason", "incident.impact.exists(i, i.reason.startsWith('Xid'))",
			ReadsOneIncident),
		Entry("the agent of an impact, which is a part of the stored reason",
			"incident.impact.exists(i, i.agent == '"+gpuAgent+"')", ReadsOneIncident),
		Entry("the agent and the reason of an impact",
			"incident.impact.exists(i, i.agent == '"+gpuAgent+"' && i.reason == 'GpuXidError')", ReadsOneIncident),
		Entry("one of two impacts", "incident.impact.exists(i, i.reason == 'A') || "+
			"incident.impact.exists(i, i.reason == 'B')", ReadsOneIncident),
		Entry("the recovery ladder, which the agent changes in place",
			"incident.impact.exists(i, i.recoveryLadder[0].action == 'RESTART_BM')", ReadsAggregate),
		Entry("the autoResolveOnValidation field of an impact",
			"incident.impact.exists(i, i.reason == 'A' && i.autoResolveOnValidation)", ReadsAggregate),
		Entry("a count of the impacts", twoImpacts, ReadsAggregate),
		Entry("an impact by its index", "incident.impact[1].entity.kind == 'gpu'", ReadsAggregate),
		Entry("the resolved field of an impact", "incident.impact.exists(i, i.reason == 'A' && !i.resolved)",
			ReadsAggregate),
		Entry("two impacts", "incident.impact.exists(i, i.reason == 'A') && "+
			"incident.impact.exists(i, i.reason == 'B')", ReadsAggregate),
		Entry("a negation", "!incident.impact.exists(i, i.reason == 'A')", ReadsAggregate),
		Entry("all the impacts", "incident.impact.all(i, i.reason == 'A')", ReadsAggregate),
	)
})

var _ = Describe("IncidentRule.EvaluateType", func() {
	DescribeTable("tells whether a failure of the type, with its selector when set, can match the rule",
		func(expression string, failure *v1alpha1.IncidentEntry, want bool) {
			matches, err := mustIncidentRule(expression).EvaluateType(failure)

			Expect(err).NotTo(HaveOccurred())
			Expect(matches).To(Equal(want))
		},
		Entry("a count of the impacts of the type", twoImpacts, gpuFailure("GpuXidError"), true),
		Entry("a count of the impacts of another type", twoImpacts, nodeFailure("node-a"), false),
		Entry("a test for the impacts", "has(incident.impact) && incident.type == 'DeviceFailed'",
			gpuFailure("GpuXidError"), true),
		Entry("the selector of a failure that has no selector", "incident.type == 'NodeFailed' || "+nodeA,
			gpuFailure("GpuXidError"), true),
		Entry("the selector of the failure", nodeA, nodeFailure("node-a"), true),
		Entry("the selector of a failure of another node", nodeA, nodeFailure("node-b"), false),
	)

	It("reports a rule that fails for the type as an EvaluationError", func() {
		_, err := mustIncidentRule("incident.missing == 'x'").EvaluateType(nodeFailure("node-a"))

		Expect(IsEvaluationError(err)).To(BeTrue(), "want an EvaluationError, got %v", err)
	})
})
