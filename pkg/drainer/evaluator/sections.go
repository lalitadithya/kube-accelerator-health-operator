package evaluator

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// CompileSections compiles the drain sections of policies, and returns an error for each rule that does not compile.
// NVSentinel: node-drainer/pkg/config/rule_sets.go: DrainRuleSet
func CompileSections(ctx context.Context, policies *pipelinepolicy.Policies) error {
	var (
		rules int
		errs  []error
	)

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		if _, err := CompilePodDrainPolicies(rule.Section.Policies); err != nil {
			errs = append(errs, fmt.Errorf("rule %s: %w", rule.Name, err))

			continue
		}

		rules++
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("failed to initialize the drain sections of the PipelinePolicies: %w", err)
	}

	if rules == 0 {
		klog.FromContext(ctx).Info("No rule of the PipelinePolicies has a drain section: the drainer drains no node")
	} else {
		klog.FromContext(ctx).Info("Read the drain sections of the PipelinePolicies", "rules", rules,
			"podLabelKeys", cache.DrainerPodLabelKeys(policies))
	}

	return nil
}
