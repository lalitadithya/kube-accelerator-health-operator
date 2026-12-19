package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// twoImpacts is a rule that matches a failure of two or more GPUs: it needs two incidents.
const twoImpacts = "incident.type == 'DeviceFailed' && size(incident.impact) >= 2"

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
		Entry("the status, and a function of the type",
			"incident.status == 'True' && incident.type.startsWith('Device')", ReadsType),
		Entry("one reason of an impact", "incident.impact.exists(i, 'GpuXidError' in i.reasons)", ReadsOneIncident),
		Entry("the type, the selector and one reason",
			"incident.type == 'DeviceFailed' && incident.impact.exists(i, i.selector.kind == 'GPU' && "+
				"'GpuXidError' in i.reasons)", ReadsOneIncident),
		Entry("one of two reasons", "incident.impact.exists(i, 'A' in i.reasons || 'B' in i.reasons)",
			ReadsOneIncident),
		Entry("a condition on one reason", "incident.impact.exists(i, i.reasons.exists(r, r.startsWith('Xid')))",
			ReadsOneIncident),
		Entry("one of two impacts", "incident.impact.exists(i, 'A' in i.reasons) || "+
			"incident.impact.exists(i, 'B' in i.reasons)", ReadsOneIncident),
		Entry("a count of the impacts", twoImpacts, ReadsAggregate),
		Entry("an impact by its index", "incident.impact[1].selector.kind == 'GPU'", ReadsAggregate),
		Entry("two reasons of one impact", "incident.impact.exists(i, 'A' in i.reasons && 'B' in i.reasons)",
			ReadsAggregate),
		Entry("two impacts", "incident.impact.exists(i, 'A' in i.reasons) && "+
			"incident.impact.exists(i, 'B' in i.reasons)", ReadsAggregate),
		Entry("a count of the reasons", "incident.impact.exists(i, size(i.reasons) >= 2)", ReadsAggregate),
		Entry("a negation", "!incident.impact.exists(i, 'A' in i.reasons)", ReadsAggregate),
		Entry("all the impacts", "incident.impact.all(i, 'A' in i.reasons)", ReadsAggregate),
		Entry("the recovery ladder", "incident.impact.exists(i, i.recoveryLadder[0].action == 'RESTART_BM')",
			ReadsAggregate),
		Entry("the message", "incident.message.contains('Xid')", ReadsAggregate),
	)
})

var _ = Describe("IncidentRule.EvaluateType", func() {
	DescribeTable("tells whether a failure of the type can match the rule",
		func(expression string, incidentType v1alpha1.IncidentType, want bool) {
			matches, err := mustIncidentRule(expression).EvaluateType(
				&v1alpha1.IncidentEntry{Type: incidentType, Status: metav1.ConditionTrue})

			Expect(err).NotTo(HaveOccurred())
			Expect(matches).To(Equal(want))
		},
		Entry("a count of the impacts of the type", twoImpacts, v1alpha1.IncidentTypeDeviceFailed, true),
		Entry("a count of the impacts of another type", twoImpacts, v1alpha1.IncidentTypeNodeFailed, false),
		Entry("a test for the impacts", "has(incident.impact) && incident.type == 'DeviceFailed'",
			v1alpha1.IncidentTypeDeviceFailed, true),
		Entry("the message", "incident.type == 'NodeFailed' || incident.message.contains('Xid')",
			v1alpha1.IncidentTypeDeviceFailed, true),
		Entry("the status of a resolved failure", "incident.status == 'False'", v1alpha1.IncidentTypeNodeFailed,
			false),
	)

	It("reports a rule that fails for the type as an EvaluationError", func() {
		_, err := mustIncidentRule("incident.missing == 'x'").EvaluateType(
			&v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue})

		Expect(IsEvaluationError(err)).To(BeTrue(), "want an EvaluationError, got %v", err)
	})
})
