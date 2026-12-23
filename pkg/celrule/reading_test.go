package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// nodeA is a rule that matches a failure whose selector selects the node node-a.
const nodeA = "incident.selector.match == 'node-a'"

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
		Entry("one of two impacts", "incident.impact.exists(i, i.reason == 'A') || "+
			"incident.impact.exists(i, i.reason == 'B')", ReadsOneIncident),
		Entry("the recovery ladder: only the entity, the reason and the agent are fields of one incident",
			"incident.impact.exists(i, i.recoveryLadder[0].action == 'RESTART_BM')", ReadsAggregate),
		Entry("two impacts", "incident.impact.exists(i, i.reason == 'A') && "+
			"incident.impact.exists(i, i.reason == 'B')", ReadsAggregate),
		Entry("a negation", "!incident.impact.exists(i, i.reason == 'A')", ReadsAggregate),
	)
})

var _ = Describe("IncidentRule.EvaluateType", func() {
	DescribeTable("tells whether a failure of the type, with its selector when set, can match the rule",
		func(ctx SpecContext, expression string, failure *v1alpha1.IncidentEntry, want bool) {
			matches, err := mustIncidentRule(expression).EvaluateType(ctx, failure)

			Expect(err).NotTo(HaveOccurred())
			Expect(matches).To(Equal(want))
		},
		Entry("the selector of a failure that has no selector", "incident.type == 'NodeFailed' || "+nodeA,
			gpuFailure("GpuXidError"), true),
		Entry("the selector of a failure of another node", nodeA, nodeFailure("node-b"), false),
	)
})
