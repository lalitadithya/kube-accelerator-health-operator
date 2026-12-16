package controller

import (
	"context"
	"fmt"

	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	remediationevaluator "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// quarantineRuleSet is one rule of a QuarantinePolicy, with its place among the rules of the policies. The place
// settles the taints and the labels of rule sets with equal priorities, and the status of an Incident records it.
type quarantineRuleSet struct {
	name  string
	order int
	rule  v1alpha1.QuarantineRule
}

// Common returns the fields that every rule set has.
func (r quarantineRuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.name, Priority: int(r.rule.Priority), Match: r.rule.Match}
}

// mergePriority is the priority of the rule set when its taint or its label conflicts with the taint or the label of
// another rule set: a priority under 0 counts as 0, as in the rule set configuration of fault-quarantine.
func (r quarantineRuleSet) mergePriority() int {
	return max(int(r.rule.Priority), 0)
}

// Policies is the rule sets of the QuarantinePolicies, with their actions, and their circuit breakers. The controller
// reads them once, when it starts, as the fault-quarantine of NVSentinel reads its configuration: a change of a policy
// takes effect when the controller starts again.
type Policies struct {
	ruleSets *ruleset.Evaluator[quarantineRuleSet]
	breakers []namedBreaker
	// tests is the rules of the RemediationPolicies that name tests, the validation rule sets of fault-quarantine.
	tests *remediationevaluator.Tests
}

// LoadPolicies reads the QuarantinePolicies with reader, which reads from the API server, and compiles their rules, in
// the order of the names of the policies and of their rules. It fails when a rule does not compile, or when a circuit
// breaker is not supported, so the controller does not start with a policy that it cannot apply. It creates the
// circuit breakers, which count the nodes and the Incidents of cache, and keep their state in ConfigMaps in namespace
// with clientset. It also reads the rules of the RemediationPolicies that name tests, for the validation of the nodes
// after their quarantine.
func LoadPolicies(ctx context.Context, reader, cache client.Reader, clientset kubernetes.Interface,
	namespace string) (*Policies, error) {
	list := &v1alpha1.QuarantinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the QuarantinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var ruleSets []quarantineRuleSet

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			ruleSets = append(ruleSets, quarantineRuleSet{
				name:  v1alpha1.RuleSetName(policy.Name, rule.Name),
				order: len(ruleSets),
				rule:  rule,
			})
		}
	}

	evaluator, err := ruleset.Compile(ruleSets)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the QuarantinePolicies: %w", err)
	}

	breakers, err := loadCircuitBreakers(ctx, list.Items, breaker.NewClient(cache, clientset), namespace)
	if err != nil {
		return nil, err
	}

	tests, err := remediationevaluator.LoadTests(ctx, reader)
	if err != nil {
		return nil, err
	}

	if len(ruleSets) == 0 {
		klog.FromContext(ctx).Info("No QuarantinePolicy: the controller quarantines no node")
	} else {
		klog.FromContext(ctx).Info("Read the QuarantinePolicies", "ruleSets", evaluator.Names(),
			"circuitBreakers", len(breakers))
	}

	return &Policies{ruleSets: evaluator, breakers: breakers, tests: tests}, nil
}
