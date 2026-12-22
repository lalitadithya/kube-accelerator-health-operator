package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// gpuAgent is the agent of the impacts of the specs: the username of the service account of its token.
const gpuAgent = "system:serviceaccount:monitors:gpu-health-monitor"

// gpuFailure returns an open failure of a GPU of a node, with the reason that its agent gave.
func gpuFailure(reason string) *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{
		Type:   v1alpha1.IncidentTypeDeviceFailed,
		Impact: []v1alpha1.Impact{{Entity: "gpu/0000:3b:00.0", Reason: gpuAgent + "/" + reason}},
	}
}

// nodeFailure returns an open failure whose selector selects node, with one impact of an agent.
func nodeFailure(node string) *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{
		Type:     v1alpha1.IncidentTypeNodeFailed,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
		Impact:   []v1alpha1.Impact{{Reason: gpuAgent + "/GpuXidError"}},
	}
}

var _ = Describe("NodeRule", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRule_EmptyMaps_EvaluateGuards
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRule_NodeWithNoAnnotations_ReportsThemAbsent
	It("evaluates the guards of a node whose maps were pruned to empty maps", func() {
		rule, err := NewNodeRule(
			`!('nvsentinel.dgxc.nvidia.com/managed' in node.metadata.labels) &&
			 !('quarantinedNodeUncordonedManually' in node.metadata.annotations)`,
		)
		Expect(err).NotTo(HaveOccurred())

		matched, err := rule.Evaluate(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pruned-node",
				Labels:      map[string]string{},
				Annotations: map[string]string{},
			},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())
	})
})

var _ = Describe("IncidentRule", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_NonBooleanResult
	It("fails for an expression that does not return a boolean", func() {
		rule, err := NewIncidentRule(`incident.impact[0].agent`)
		Expect(err).NotTo(HaveOccurred())

		_, err = rule.Evaluate(gpuFailure("Xid79"))
		Expect(err).To(MatchError(ContainSubstring("expression did not return a boolean")))
	})
})

var _ = Describe("The rule view of a failure", func() {
	DescribeTable("gives each impact its entity as kind and match, its bare reason, and its agent apart",
		func(expression string, failure *v1alpha1.IncidentEntry, want bool) {
			matched, err := mustIncidentRule(expression).Evaluate(failure)

			Expect(err).NotTo(HaveOccurred())
			Expect(matched).To(Equal(want))
		},
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestRoundTrip
		Entry("the bare reason, which matches the stored reason agent/Reason",
			"incident.impact.exists(i, i.reason == 'GpuXidError')", gpuFailure("GpuXidError"), true),
		Entry("the agent of the reason", "incident.impact.exists(i, i.agent == '"+gpuAgent+"')",
			gpuFailure("GpuXidError"), true),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestEvaluate
		Entry("the kind and the match of a device",
			"incident.impact.exists(i, i.entity.kind == 'gpu' && i.entity.match == '0000:3b:00.0')",
			gpuFailure("GpuXidError"), true),
	)
})

var _ = Describe("CheckBooleanExpression", func() {
	DescribeTable("accepts an expression that can return a boolean",
		func(variable, expression, wantErr string) {
			err := CheckBooleanExpression(variable, expression)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())

				return
			}

			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/DynFieldRead
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/BooleanComparison
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/BooleanLiteral
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/DynBooleanFieldRead_Accepted
		Entry("a dyn field read", IncidentVar, `incident.type`, ""),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/IntExpression
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/StringLiteral
		// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NonBooleanExpression_ReturnsErrRuleExpression
		Entry("not an int expression", IncidentVar, `1 + 1`, "int"),
	)
})

var _ = Describe("NewIncidentRule and NewNodeRule", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNewRule_InvalidExpression
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/ParseError
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestCompile_Errors/BadExpression
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_evaluator_test.go: TestNodeToSkipLabelRuleEvaluator/Invalid expression
	// NVSentinel: fault-quarantine/pkg/evaluator/rule_set_evaluator_test.go: TestCreateEvaluators/Invalid expression
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/UnparseableExpression_ReturnsErrRuleExpression
	// NVSentinel: commons/pkg/ruleset/validate_test.go: TestValidate/NodeRuleReadsEvent_ReturnsErrRuleExpression
	It("reject an expression that does not parse or does not check", func() {
		_, err := NewIncidentRule("incident.type ==")
		Expect(err).To(MatchError(ContainSubstring("failed to parse expression")))

		_, err = NewNodeRule("invalid.expression")
		Expect(err).To(MatchError(ContainSubstring("failed to check expression")))
	})
})
