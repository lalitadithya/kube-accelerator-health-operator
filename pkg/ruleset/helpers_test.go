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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// testRuleSet is a rule set as a caller stores it: the fields that every rule set has, and the outcome of the stage.
// Action stands for that outcome, such as the remediation section of a rule of a PipelinePolicy.
type testRuleSet struct {
	RuleSet

	Action string
}

// Common returns the fields that every rule set has.
func (r testRuleSet) Common() RuleSet {
	return r.RuleSet
}

var _ Entry = testRuleSet{}

// The expressions of the rules of the specs, for the failure of testEntry and the Node of testNode.
const (
	nodeMatches     = `node.metadata.name == "node-a"`
	nodeMisses      = `node.metadata.name == "other"`
	nodeFails       = `node.metadata.labels["missing"] == "x"`
	incidentMatches = `incident.type == "NodeFailed"`
	incidentMisses  = `incident.type == "DeviceFailed"`
	incidentFails   = `incident["missing"] == "x"`
)

func ruleSetAll(name string, priority int, expressions ...string) testRuleSet {
	return testRuleSet{RuleSet: RuleSet{Name: name, Priority: priority, Match: v1alpha1.Match{All: rules(expressions)}}}
}

func ruleSetAny(name string, priority int, expressions ...string) testRuleSet {
	return testRuleSet{RuleSet: RuleSet{Name: name, Priority: priority, Match: v1alpha1.Match{Any: rules(expressions)}}}
}

// withAction gives the rule set the outcome REBOOT.
func withAction(ruleSet testRuleSet) testRuleSet {
	ruleSet.Action = "REBOOT"

	return ruleSet
}

// rules gives each expression the kind of the variable that it reads: Incident for incident, and Node otherwise.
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

// testEntry returns an open failure of a node.
func testEntry() *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed, Status: metav1.ConditionTrue}
}

func testNode() *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"pool": "gpu"}}}
}

// compileRuleSets compiles ruleSets, and fails the spec when they do not compile.
func compileRuleSets(ruleSets []testRuleSet) *Evaluator[testRuleSet] {
	evaluator, err := Compile(ruleSets)
	Expect(err).NotTo(HaveOccurred())

	return evaluator
}

// first evaluates the rule sets of evaluator for one failure and its Node, as a stage does for an Incident with one
// open failure. It accepts every rule set.
func first(evaluator *Evaluator[testRuleSet], input Input) (testRuleSet, bool, error) {
	winner, _, matched, err := evaluator.First([]Input{input}, nil)

	return winner, matched, err
}

// names returns the names of ruleSets.
func names(ruleSets []testRuleSet) []string {
	out := make([]string, 0, len(ruleSets))

	for _, ruleSet := range ruleSets {
		out = append(out, ruleSet.Name)
	}

	return out
}

// expectEvaluationError checks that err is, or wraps, an *EvaluationError of the rule set ruleSet.
func expectEvaluationError(err error, ruleSet string) {
	var evalErr *EvaluationError

	Expect(errors.As(err, &evalErr)).To(BeTrue(), "want *EvaluationError, got %v", err)
	Expect(evalErr.RuleSet).To(Equal(ruleSet))
}

// joinedErrors returns the errors that errors.Join combined into err.
func joinedErrors(err error) []error {
	var joined interface{ Unwrap() []error }

	if !errors.As(err, &joined) {
		return nil
	}

	return joined.Unwrap()
}

// The specs write the policies as a user writes them in YAML. The Go types cannot hold some shapes that the API server
// rejects, such as an empty list.

// createPolicy creates a PipelinePolicy with rules, and deletes it after the spec. It returns the error of the API
// server.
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

// policyRule returns a rule of a policy with name and match. outcome gives the sections of the stages, as pairs of a
// key and a value. With no outcome, the rule has an enabled remediation section, so that a rule has a section.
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

// section returns the key and the value of the section of a stage, with enabled. fields gives the other fields of the
// section, as pairs of a key and a value.
func section(stage string, enabled bool, fields ...any) []any {
	value := map[string]any{"enabled": enabled}
	for i := 0; i+1 < len(fields); i += 2 {
		value[fields[i].(string)] = fields[i+1]
	}

	return []any{stage, value}
}

func allOf(matchRules ...map[string]any) map[string]any {
	return map[string]any{"all": anyList(matchRules)}
}

func anyOf(matchRules ...map[string]any) map[string]any {
	return map[string]any{"any": anyList(matchRules)}
}

func anyList(matchRules []map[string]any) []any {
	list := make([]any, 0, len(matchRules))
	for _, rule := range matchRules {
		list = append(list, rule)
	}

	return list
}

func nodeRule(expression string) map[string]any {
	return map[string]any{"kind": string(v1alpha1.RuleKindNode), "expression": expression}
}

func incidentRule(expression string) map[string]any {
	return map[string]any{"kind": string(v1alpha1.RuleKindIncident), "expression": expression}
}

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

// storedPolicy reads the PipelinePolicy that the API server stored.
func storedPolicy(ctx context.Context, policy *unstructured.Unstructured) *v1alpha1.PipelinePolicy {
	stored := &v1alpha1.PipelinePolicy{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(policy), stored)).To(Succeed())

	return stored
}

// compilePolicyRules compiles the rules of a PipelinePolicy, as the package pipelinepolicy does when a stage starts.
func compilePolicyRules(policy *v1alpha1.PipelinePolicy) (*Evaluator[testRuleSet], error) {
	ruleSets := make([]testRuleSet, 0, len(policy.Spec.Rules))
	for _, rule := range policy.Spec.Rules {
		ruleSets = append(ruleSets, testRuleSet{RuleSet: RuleSet{
			Name:     v1alpha1.RuleSetName(policy.Name, rule.Name),
			Priority: int(rule.Priority),
			Match:    rule.Match,
		}})
	}

	return Compile(ruleSets)
}

// createNode creates a node with labels, and the hostname label that every node has, and deletes it after the spec. It
// returns the node as the API server serves it.
func createNode(ctx context.Context, labels map[string]string) *corev1.Node {
	name := uniqueName("node")

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
		corev1.LabelHostname: name,
	}}}
	for key, value := range labels {
		node.Labels[key] = value
	}

	Expect(env.Client.Create(ctx, node)).To(Succeed())
	g.DeferCleanup(func(ctx context.Context) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
	})

	served := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), served)).To(Succeed())

	return served
}
