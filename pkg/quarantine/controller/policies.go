package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/evaluator"
	remediationevaluator "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
)

// Policies is the rule sets of the QuarantinePolicies, with their actions, and
// their circuit breakers. The controller reads them once, when it starts, as
// the fault-quarantine of NVSentinel reads its configuration: a change of a
// policy takes effect when the controller starts again.
type Policies struct {
	ruleSetEvals []evaluator.RuleSetEvaluatorIface
	rulesets     rulesetsConfig
	breakers     []namedBreaker
	// tests is the rules of the RemediationPolicies that name tests, the validation rule sets of fault-quarantine.
	tests *remediationevaluator.Tests
}

// LoadPolicies reads the QuarantinePolicies with reader, which reads from the
// API server, and compiles their rules, in the order of the names of the
// policies and of their rules. It fails when a rule does not compile, or when
// a circuit breaker is not supported, so the controller does not start with a
// policy that it cannot apply. It creates the circuit breakers, which count
// the nodes and the Incidents of cache, and keep their state in ConfigMaps in
// namespace with clientset. It also reads the rules of the RemediationPolicies that name tests, for the validation
// of the nodes after their quarantine.
func LoadPolicies(ctx context.Context, reader, cache client.Reader, clientset kubernetes.Interface,
	namespace string) (*Policies, error) {
	list := &v1alpha1.QuarantinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the QuarantinePolicies: %w", err)
	}

	slices.SortFunc(list.Items, func(a, b v1alpha1.QuarantinePolicy) int {
		return strings.Compare(a.Name, b.Name)
	})

	ruleSetEvals, err := initializeRuleSetEvaluators(list.Items)
	if err != nil {
		return nil, err
	}

	breakers, err := loadCircuitBreakers(ctx, list.Items, &breakerClient{cache: cache, clientset: clientset}, namespace)
	if err != nil {
		return nil, err
	}

	tests, err := remediationevaluator.LoadTests(ctx, reader)
	if err != nil {
		return nil, err
	}

	names := make([]string, 0, len(list.Items))
	for _, policy := range list.Items {
		names = append(names, policy.Name)
	}

	if len(names) == 0 {
		klog.FromContext(ctx).Info("No QuarantinePolicy: the controller quarantines no node")
	} else {
		klog.FromContext(ctx).Info("Read the QuarantinePolicies", "policies", names, "ruleSets", len(ruleSetEvals),
			"circuitBreakers", len(breakers))
	}

	return &Policies{
		ruleSetEvals: ruleSetEvals,
		rulesets:     buildRulesetsConfig(list.Items),
		breakers:     breakers,
		tests:        tests,
	}, nil
}

// initializeRuleSetEvaluators compiles the rules of every policy, and reports the errors of all of them.
func initializeRuleSetEvaluators(policies []v1alpha1.QuarantinePolicy) ([]evaluator.RuleSetEvaluatorIface, error) {
	var (
		ruleSetEvals []evaluator.RuleSetEvaluatorIface
		errs         []error
	)

	for i := range policies {
		evals, err := evaluator.InitializeRuleSetEvaluators(&policies[i])
		if err != nil {
			errs = append(errs, fmt.Errorf("QuarantinePolicy %s: %w", policies[i].Name, err))

			continue
		}

		ruleSetEvals = append(ruleSetEvals, evals...)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize all rule set evaluators: %w", err)
	}

	return ruleSetEvals, nil
}

// buildRulesetsConfig builds the rulesets configuration maps from the rules of the policies. The order of a rule set
// counts across the policies, which are in the order of their names.
func buildRulesetsConfig(policies []v1alpha1.QuarantinePolicy) rulesetsConfig {
	taintConfigMap := make(map[string]*v1.Taint)
	labelConfigMap := make(map[string]*v1alpha1.QuarantineLabel)
	cordonConfigMap := make(map[string]bool)
	ruleSetPriorityMap := make(map[string]int)
	ruleSetOrderMap := make(map[string]int)

	order := 0

	for i := range policies {
		policy := &policies[i]

		for j := range policy.Spec.Rules {
			ruleSet := &policy.Spec.Rules[j]
			name := evaluator.RuleSetName(policy, *ruleSet)

			ruleSetOrderMap[name] = order
			order++

			if ruleSet.Taint != nil {
				taintConfigMap[name] = ruleSet.Taint
			}

			if ruleSet.Label != nil {
				labelConfigMap[name] = ruleSet.Label
			}

			if ruleSet.Cordon {
				cordonConfigMap[name] = true
			}

			if ruleSet.Priority > 0 {
				ruleSetPriorityMap[name] = int(ruleSet.Priority)
			}
		}
	}

	return rulesetsConfig{
		TaintConfigMap:     taintConfigMap,
		LabelConfigMap:     labelConfigMap,
		CordonConfigMap:    cordonConfigMap,
		RuleSetPriorityMap: ruleSetPriorityMap,
		RuleSetOrderMap:    ruleSetOrderMap,
	}
}
