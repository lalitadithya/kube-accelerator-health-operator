package ruleset

import (
	"errors"
	"strings"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testRuleSet is a rule set as a caller stores it: the fields that every rule set has.
type testRuleSet struct {
	RuleSet
}

// Common returns the fields that every rule set has.
func (r testRuleSet) Common() RuleSet {
	return r.RuleSet
}

var _ Item = testRuleSet{}

// The expressions of the Node rules of the specs, for the Node of testNode.
const (
	// nodeMatches is a Node rule that matches testNode.
	nodeMatches = `node.metadata.name == "node-a"`
	// nodeMisses is a Node rule that does not match testNode.
	nodeMisses = `node.metadata.name == "other"`
	// nodeFails is a Node rule that fails on testNode.
	nodeFails = `node.metadata.labels["missing"] == "x"`
)

// ruleSetAll returns a rule set with name and priority, whose all list has a rule for each of expressions.
func ruleSetAll(name string, priority int, expressions ...string) testRuleSet {
	return testRuleSet{
		RuleSet: RuleSet{
			Name:     name,
			Priority: priority,
			Match:    incidentv1alpha1.Match{All: rules(expressions)},
		},
	}
}

// ruleSetAny returns a rule set with name and priority, whose any list has a rule for each of expressions.
func ruleSetAny(name string, priority int, expressions ...string) testRuleSet {
	return testRuleSet{
		RuleSet: RuleSet{
			Name:     name,
			Priority: priority,
			Match:    incidentv1alpha1.Match{Any: rules(expressions)},
		},
	}
}

// rules gives each expression the kind Incident when it starts with incident, else the kind Node.
func rules(expressions []string) []incidentv1alpha1.Rule {
	matchRules := make([]incidentv1alpha1.Rule, 0, len(expressions))

	for _, expression := range expressions {
		kind := incidentv1alpha1.RuleKindNode
		if strings.HasPrefix(expression, "incident") {
			kind = incidentv1alpha1.RuleKindIncident
		}

		matchRules = append(matchRules, incidentv1alpha1.Rule{Kind: kind, Expression: expression})
	}

	return matchRules
}

// fullInput is the entry and the Node that every rule of the specs reads.
func fullInput() Input {
	return Input{Entry: testEntry(), Node: testNode()}
}

// gpuXidError is the reason of the impacts of the specs.
const gpuXidError = "GpuXidError"

// specStage is the stage of the evaluations of the specs, in the metrics.
const specStage = "spec"

// gpuAgent is the agent that reports the impacts of the specs.
const gpuAgent = "monitors/gpu-health-monitor"

// testEntry returns an unresolved entry of the node of testNode, with one impact of an agent.
func testEntry() *incidentv1alpha1.IncidentEntry {
	return &incidentv1alpha1.IncidentEntry{
		Type:     incidentv1alpha1.IncidentTypeNodeFailed,
		Selector: &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: "node-a"},
		Impact:   []incidentv1alpha1.Impact{{Reason: gpuXidError, Agent: gpuAgent}},
	}
}

// testNode returns the Node node-a with the label pool=gpu.
func testNode() *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"pool": "gpu"}}}
}

// compileRuleSets compiles ruleSets, and fails the spec when they do not compile.
func compileRuleSets(ruleSets []testRuleSet) *Evaluator[testRuleSet] {
	evaluator, err := Compile(ruleSets)
	Expect(err).NotTo(HaveOccurred())

	return evaluator
}

// expectEvaluationError checks that err is, or wraps, an *EvaluationError of the rule set ruleSet.
func expectEvaluationError(err error, ruleSet string) {
	Expect(err).To(HaveOccurred())

	var evalErr *EvaluationError

	Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *EvaluationError, got %v", err)
	Expect(evalErr.RuleSet).To(Equal(ruleSet))
}
