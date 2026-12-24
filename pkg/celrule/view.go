package celrule

import (
	"encoding/json"
	"fmt"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The keys of the views that more than one view has.
const (
	// reasonKey is the reason of an impact or of a report.
	reasonKey = "reason"
	// agentKey is the agent of an impact or of a report.
	agentKey = "agent"
	// scopeKey is the scope of a recovery step or of an impact of a report.
	scopeKey = "scope"
)

// entryView returns entry as a rule reads it: each field under its JSON name, also a zero value.
// NVSentinel: commons/pkg/celrule/roundtrip.go: RoundTrip
func entryView(entry *incidentv1alpha1.IncidentEntry) map[string]any {
	impacts := make([]any, 0, len(entry.Impact))

	for _, impact := range entry.Impact {
		item := map[string]any{
			"entity":          nil,
			reasonKey:         impact.Reason,
			agentKey:          impact.Agent,
			"resolved":        impact.Resolved,
			"recoveryLadder":  nil,
			"validationTests": nil,
		}

		if device, ok := incidentv1alpha1.SelectorOf(impact.Entity); ok {
			item["entity"] = selectorView(&device)
		}

		if impact.RecoveryLadder != nil {
			item["recoveryLadder"] = ladderView(impact.RecoveryLadder)
		}

		if impact.ValidationTests != nil {
			item["validationTests"] = testsView(impact.ValidationTests)
		}

		impacts = append(impacts, item)
	}

	return map[string]any{
		"type":     string(entry.Type),
		"selector": selectorView(entry.Selector),
		"impact":   impacts,
	}
}

// selectorView returns the kind and the match of selector, or nil for no selector.
func selectorView(selector *incidentv1alpha1.EntitySelector) any {
	if selector == nil {
		return nil
	}

	return map[string]any{"kind": selector.Kind, "match": selector.Match}
}

// ladderView returns the scope and the action of each recovery step of ladder, or an empty list for no step.
func ladderView(ladder []incidentv1alpha1.RecoveryStep) []any {
	views := make([]any, 0, len(ladder))

	for _, step := range ladder {
		views = append(views, map[string]any{
			scopeKey: string(step.Scope),
			"action": step.Action,
		})
	}

	return views
}

// testsView returns the names of tests, or an empty list for no test.
func testsView(tests []string) []any {
	views := make([]any, 0, len(tests))

	for _, test := range tests {
		views = append(views, test)
	}

	return views
}

// reportImpactsView returns the scope, the kind and the identifier of each impact of a report.
func reportImpactsView(impacts []incidentv1alpha1.ReportImpact) []any {
	views := make([]any, 0, len(impacts))

	for _, impact := range impacts {
		views = append(views, map[string]any{
			scopeKey:        string(impact.Scope),
			"componentKind": impact.ComponentKind,
			"id":            impact.ID,
			"name":          impact.Name,
			"label":         impact.Label,
		})
	}

	return views
}

// ReportView returns the report spec of an incident as an override rule reads it: each field, also a zero value.
// NVSentinel: commons/pkg/celevent/celevent.go: BuildEventMap
func ReportView(report *incidentv1alpha1.IncidentReportSpec) (map[string]any, error) {
	measurements := make(map[string]any, len(report.Measurements))

	for key, measurement := range report.Measurements {
		var data any
		if err := json.Unmarshal(measurement.Raw, &data); err != nil {
			return nil, fmt.Errorf("failed to decode the measurement %q: %w", key, err)
		}

		measurements[key] = data
	}

	return map[string]any{
		"node":            report.Node,
		agentKey:          report.Agent,
		reasonKey:         report.Reason,
		"status":          string(report.Status),
		"dryRun":          report.DryRun,
		"measurements":    measurements,
		"impacts":         reportImpactsView(report.Impacts),
		"recoveryLadder":  ladderView(report.RecoveryLadder),
		"validationTests": testsView(report.ValidationTests),
	}, nil
}
