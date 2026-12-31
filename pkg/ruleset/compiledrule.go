package ruleset

import (
	"context"
	"fmt"
	"regexp"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// compiledRule holds one compiled rule of the kind Incident, Node or Pod.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule
type compiledRule struct {
	// path names the rule in the errors, such as match.all[1].
	path string
	// incident is the compiled rule of the kind Incident, or nil.
	incident *celrule.IncidentRule
	// node is the compiled rule of the kind Node, or nil.
	node *celrule.NodeRule
	// pod is the compiled rule of the kind Pod, or nil.
	pod *celrule.PodRule
	// namespaces matches the namespaces of the namespace glob of a Pod rule, or is nil for each namespace.
	namespaces *regexp.Regexp
}

// evaluate evaluates the rule against the entry, the Node or the pod of input.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluateInput
func (r compiledRule) evaluate(ctx context.Context, input Input) (bool, error) {
	if r.pod != nil {
		if input.Pod == nil {
			return false, fmt.Errorf("%w: a %s rule needs the pod", ErrMissingInput, incidentv1alpha1.RuleKindPod)
		}

		if r.namespaces != nil && !r.namespaces.MatchString(input.Pod.Namespace) {
			return false, nil
		}

		return r.pod.Evaluate(ctx, input.Pod)
	}

	if r.incident != nil {
		return r.evaluateIncident(ctx, input)
	}

	if input.Node == nil {
		if input.AnyNode {
			return true, nil
		}

		return false, fmt.Errorf("%w: a %s rule needs the Node", ErrMissingInput, incidentv1alpha1.RuleKindNode)
	}

	return r.node.Evaluate(ctx, input.Node, input.ResourceSlices)
}

// evaluateIncident evaluates the Incident rule against the entry of input, or matches with AnyEntry and no entry.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluateInput
func (r compiledRule) evaluateIncident(ctx context.Context, input Input) (bool, error) {
	if input.Entry == nil {
		if input.AnyEntry {
			return true, nil
		}

		return false, fmt.Errorf("%w: an %s rule needs the entry", ErrMissingInput, incidentv1alpha1.RuleKindIncident)
	}

	if input.TypeOnly {
		return r.incident.EvaluateType(ctx, input.Entry)
	}

	return r.incident.Evaluate(ctx, input.Entry)
}
