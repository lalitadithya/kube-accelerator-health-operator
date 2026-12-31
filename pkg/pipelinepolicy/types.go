package pipelinepolicy

import (
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Stage is one stage of the pipeline: its name in the metrics of the rule sets, and its policy in a rule.
type Stage[S any] struct {
	// Name names the stage in the metrics of the rule sets.
	Name string
	// Policy gives the policy of the stage in a rule, or nil when the rule has no policy of the stage.
	Policy func(rule *incidentv1alpha1.PipelineRule) *S
}

// Rule is a rule of the PipelinePolicies, with the policy of one stage.
type Rule[S any] struct {
	// Name is the name of the rule, such as gpu-failures: no other PipelinePolicy has a rule with this name.
	Name string
	// Priority is the priority of the rule.
	Priority int32
	// Match is the match of the rule.
	Match incidentv1alpha1.Match
	// Policy is the policy of the stage in the rule.
	Policy *S
}
