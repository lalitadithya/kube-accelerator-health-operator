package evaluator

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// CompilePolicies compiles the drain policies of policies, and returns an error for each rule that does not compile.
// NVSentinel: node-drainer/pkg/config/config.go: validateAndSetDefaults
func CompilePolicies(ctx context.Context, policies *pipelinepolicy.Policies, kinds incidentv1alpha1.DeviceKinds) error {
	logger := klog.FromContext(ctx)

	var (
		compiledRules int
		errs          []error
	)

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		if _, err := CompilePodDrainPolicies(rule.Policy.PodPolicies, kinds); err != nil {
			errs = append(errs, fmt.Errorf("failed to compile the drain policy of rule %s: %w", rule.Name, err))

			continue
		}

		compiledRules++
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("failed to initialize the drain policies of the PipelinePolicies: %w", err)
	}

	if compiledRules == 0 {
		logger.Info("No rule of the PipelinePolicies has a drain policy: the drainer drains no node")
	} else {
		logger.Info("Read the drain policies of the PipelinePolicies", "rules", compiledRules)
	}

	return nil
}
