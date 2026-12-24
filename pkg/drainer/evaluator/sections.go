package evaluator

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// CompileSections compiles the drain sections of policies, and returns an error for each rule that does not compile.
// NVSentinel: node-drainer/pkg/config/config.go: validateAndSetDefaults
func CompileSections(ctx context.Context, policies *pipelinepolicy.Policies, kinds incidentv1alpha1.DeviceKinds) error {
	logger := klog.FromContext(ctx)

	var (
		compiledRules int
		errs          []error
	)

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		if _, err := CompilePodDrainPolicies(rule.Section.Policies, kinds); err != nil {
			errs = append(errs, fmt.Errorf("failed to compile the drain section of rule %s: %w", rule.Name, err))

			continue
		}

		compiledRules++
	}

	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("failed to initialize the drain sections of the PipelinePolicies: %w", err)
	}

	if compiledRules == 0 {
		logger.Info("No rule of the PipelinePolicies has a drain section: the drainer drains no node")
	} else {
		logger.Info("Read the drain sections of the PipelinePolicies", "rules", compiledRules)
	}

	return nil
}
