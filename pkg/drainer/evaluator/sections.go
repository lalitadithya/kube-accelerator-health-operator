package evaluator

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// Sections holds the drain sections of the rules of the PipelinePolicies, with their compiled pod policies. The drainer
// compiles them once, at startup, as node-drainer reads its configuration. A policy change takes effect at the next
// start of the drainer.
type Sections struct {
	// podPolicies are the compiled pod policies of each rule with a drain section, by the name of the rule. Their pod
	// policies replace the drain outcome of NVSentinel.
	podPolicies map[string]*PodPolicyMatcher
	// nodeExpressions are the expressions of the Node rules of these rules. The node cache keeps the fields that they
	// read.
	nodeExpressions []string
	// podLabelKeys are the pod labels that the selectors of the pod policies read. The pod cache keeps only these
	// labels.
	podLabelKeys []string
}

// CompileSections compiles the pod policies of the drain sections of policies. It fails when a section does not
// compile, or uses a feature that the drainer does not support yet. So the drainer never starts with a policy that it
// cannot apply. It returns an error for each rule that does not compile.
// NVSentinel: node-drainer/pkg/config/rule_sets.go: DrainRuleSet
func CompileSections(ctx context.Context, policies *pipelinepolicy.Policies) (*Sections, error) {
	sections := &Sections{podPolicies: map[string]*PodPolicyMatcher{}}
	labelKeys := map[string]bool{}

	var errs []error

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		podPolicies, err := compileSection(rule.Section)
		if err != nil {
			errs = append(errs, fmt.Errorf("rule %s: %w", rule.Name, err))

			continue
		}

		sections.podPolicies[rule.Name] = podPolicies

		for _, key := range podPolicies.LabelKeys() {
			labelKeys[key] = true
		}

		// NVSentinel: node-drainer/pkg/config/rule_sets.go: NodeRuleExpressions
		// NVSentinel: node-drainer/pkg/config/rule_sets.go: rulesOfKind
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if r.Kind == v1alpha1.RuleKindNode {
				sections.nodeExpressions = append(sections.nodeExpressions, r.Expression)
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize the drain sections of the PipelinePolicies: %w", err)
	}

	for key := range labelKeys {
		sections.podLabelKeys = append(sections.podLabelKeys, key)
	}

	slices.Sort(sections.podLabelKeys)

	if len(sections.podPolicies) == 0 {
		klog.FromContext(ctx).Info("No rule of the PipelinePolicies has a drain section: the drainer drains no node")
	} else {
		klog.FromContext(ctx).Info("Read the drain sections of the PipelinePolicies", "rules",
			len(sections.podPolicies), "podLabelKeys", sections.podLabelKeys)
	}

	return sections, nil
}

// compileSection compiles the pod policies of a drain section. A section with `enabled: false` has no pod policy, and
// stops the drain.
func compileSection(section *v1alpha1.DrainSection) (*PodPolicyMatcher, error) {
	if section.OnlyPodRequestingDevices {
		return nil, errors.New("onlyPodRequestingDevices is not supported yet")
	}

	return CompilePodDrainPolicies(section.Policies)
}

// NodeFields returns the Node fields that the Node rules of the drain sections read. The node cache keeps only these
// fields.
func (s *Sections) NodeFields() nodecache.Keys {
	return informers.NodeFieldsWithRules(s.nodeExpressions)
}

// PodLabelKeys returns the pod labels that the pod cache keeps.
func (s *Sections) PodLabelKeys() []string {
	return slices.Clone(s.podLabelKeys)
}
