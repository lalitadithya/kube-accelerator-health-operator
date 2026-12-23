package ruleset

import (
	"context"
	"errors"
	"strings"

	g "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testRuleSet is a rule set as a caller stores it: the fields that every rule set has.
type testRuleSet struct {
	RuleSet
}

// Common returns the fields that every rule set has.
func (r testRuleSet) Common() RuleSet {
	return r.RuleSet
}

var _ Entry = testRuleSet{}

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
	return testRuleSet{RuleSet: RuleSet{Name: name, Priority: priority, Match: v1alpha1.Match{All: rules(expressions)}}}
}

// ruleSetAny returns a rule set with name and priority, whose any list has a rule for each of expressions.
func ruleSetAny(name string, priority int, expressions ...string) testRuleSet {
	return testRuleSet{RuleSet: RuleSet{Name: name, Priority: priority, Match: v1alpha1.Match{Any: rules(expressions)}}}
}

// rules gives each expression the kind Incident when it starts with incident, else the kind Node.
func rules(expressions []string) []v1alpha1.Rule {
	out := make([]v1alpha1.Rule, 0, len(expressions))

	for _, expression := range expressions {
		kind := v1alpha1.RuleKindNode
		if strings.HasPrefix(expression, "incident") {
			kind = v1alpha1.RuleKindIncident
		}

		out = append(out, v1alpha1.Rule{Kind: kind, Expression: expression})
	}

	return out
}

// fullInput is the failure and the Node that every rule of the specs reads.
func fullInput() Input {
	return Input{Entry: testEntry(), Node: testNode()}
}

// gpuXidError is the reason of the impacts of the specs.
const gpuXidError = "GpuXidError"

// gpuAgent is the agent that reports the impacts of the specs.
const gpuAgent = "monitors/gpu-health-monitor"

// testEntry returns an open failure of the node of testNode, with one impact of an agent.
func testEntry() *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: "node-a"},
		Impact:   []v1alpha1.Impact{{Reason: gpuXidError, Agent: gpuAgent}}}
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

// first evaluates each rule set of evaluator for input, as a stage does for an Incident with one open failure.
func first(ctx context.Context, evaluator *Evaluator[testRuleSet], input Input) (testRuleSet, bool, error) {
	winner, matched, err := evaluator.First(ctx, input, nil)

	return winner, matched, err
}

// expectEvaluationError checks that err is, or wraps, an *EvaluationError of the rule set ruleSet.
func expectEvaluationError(err error, ruleSet string) {
	var evalErr *EvaluationError

	Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *EvaluationError, got %v", err)
	Expect(evalErr.RuleSet).To(Equal(ruleSet))
}

// createPolicy creates a PipelinePolicy with rules of any shape, as YAML has, and returns the error of the API server.
func createPolicy(ctx context.Context, policyRules ...map[string]any) (*unstructured.Unstructured, error) {
	ruleList := make([]any, 0, len(policyRules))
	for _, rule := range policyRules {
		ruleList = append(ruleList, rule)
	}

	policy := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"rules": ruleList}}}
	policy.SetGroupVersionKind(v1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	policy.SetName(uniqueName("pipelinepolicy"))

	err := env.Client.Create(ctx, policy)
	if err == nil {
		g.DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, policy))).To(Succeed())
		})
	}

	return policy, err
}

// policyRule returns a rule with name, match, and the key and value pairs of outcome, else an enabled remediation.
func policyRule(name string, match map[string]any, outcome ...any) map[string]any {
	rule := map[string]any{"name": name}
	if match != nil {
		rule["match"] = match
	}

	if len(outcome) == 0 {
		outcome = section("remediation", true)
	}

	for i := 0; i+1 < len(outcome); i += 2 {
		rule[outcome[i].(string)] = outcome[i+1]
	}

	return rule
}

// section returns the key and the value of the section of stage, with enabled and the key and value pairs of fields.
func section(stage string, enabled bool, fields ...any) []any {
	value := map[string]any{"enabled": enabled}
	for i := 0; i+1 < len(fields); i += 2 {
		value[fields[i].(string)] = fields[i+1]
	}

	return []any{stage, value}
}

// allOf returns a match with the all list matchRules.
func allOf(matchRules ...map[string]any) map[string]any {
	return map[string]any{"all": anyList(matchRules)}
}

// anyList returns matchRules as a list of any.
func anyList(matchRules []map[string]any) []any {
	list := make([]any, 0, len(matchRules))
	for _, rule := range matchRules {
		list = append(list, rule)
	}

	return list
}

// nodeRule returns a Node rule with expression.
func nodeRule(expression string) map[string]any {
	return map[string]any{"kind": string(v1alpha1.RuleKindNode), "expression": expression}
}

// podRule returns a Pod rule with expression.
func podRule(expression string) map[string]any {
	return map[string]any{"kind": string(v1alpha1.RuleKindPod), "expression": expression}
}

// expectInvalid checks that the API server rejected a policy as invalid, with each of messages.
func expectInvalid(err error, messages ...string) {
	Expect(apierrors.IsInvalid(err)).To(BeTrue(), "want an invalid policy, got %v", err)

	for _, message := range messages {
		Expect(err).To(MatchError(ContainSubstring(message)))
	}
}
