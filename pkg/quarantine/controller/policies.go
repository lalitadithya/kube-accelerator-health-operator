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

// quarantineRuleSet is one rule of a QuarantinePolicy, with its order among the rules of all the policies. For equal
// priorities, the order decides the taints and the labels, and the status of an Incident records it.
type quarantineRuleSet struct {
	name  string
	order int32
	rule  v1alpha1.QuarantineRule
}

// Common returns the fields that every rule set has.
func (r quarantineRuleSet) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: r.name, Priority: int(r.rule.Priority), Match: r.rule.Match}
}

// mergePriority returns the priority of the rule set when its taint or its label conflicts with another rule set. A
// priority under 0 counts as 0, as in fault-quarantine.
func (r quarantineRuleSet) mergePriority() int32 {
	return max(r.rule.Priority, 0)
}

// Policies holds the rule sets and the circuit breakers of the QuarantinePolicies. The controller reads them once,
// when it starts. A change of a policy takes effect at the next start of the controller.
type Policies struct {
	ruleSets *ruleset.Evaluator[quarantineRuleSet]
	breakers []namedBreaker
	// tests holds the rules of the RemediationPolicies that name tests.
	tests *remediationevaluator.Tests
}

// LoadPolicies reads the QuarantinePolicies from the API server with reader, and compiles their rules in the order of
// the policy names. It fails for a rule that does not compile, or for a circuit breaker that the stage does not
// support. Thus the controller does not start with a policy that it cannot apply. The circuit breakers count the nodes
// and the Incidents of cache, and keep their state in ConfigMaps in namespace. LoadPolicies also reads the tests of
// the RemediationPolicies.
func LoadPolicies(ctx context.Context, reader, cache client.Reader, clientset kubernetes.Interface,
	namespace string) (*Policies, error) {
	list := &v1alpha1.QuarantinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the QuarantinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var (
		ruleSets []quarantineRuleSet
		order    int32
	)

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			ruleSets = append(ruleSets, quarantineRuleSet{
				name:  v1alpha1.RuleSetName(policy.Name, rule.Name),
				order: order,
				rule:  rule,
			})
			order++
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
