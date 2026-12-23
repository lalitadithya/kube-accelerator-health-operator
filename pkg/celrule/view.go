package celrule

import (
	"encoding/json"
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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

// failureView returns the failure of entry as a rule reads it: each field under its JSON name, also a zero value.
// NVSentinel: commons/pkg/celrule/roundtrip.go: RoundTrip
func failureView(entry *v1alpha1.IncidentEntry) map[string]any {
	impacts := make([]any, 0, len(entry.Impact))

	for _, impact := range entry.Impact {
		item := map[string]any{"entity": nil, reasonKey: impact.Reason, agentKey: impact.Agent,
			"resolved": impact.Resolved,
			"recoveryLadder": listView(impact.RecoveryLadder, func(step v1alpha1.RecoveryStep) any {
				return map[string]any{scopeKey: string(step.Scope), "action": step.Action}
			}),
			"validationTests": listView(impact.ValidationTests, func(test string) any { return test }),
		}

		if device, ok := v1alpha1.SelectorOf(impact.Entity); ok {
			item["entity"] = selectorView(&device)
		}

		impacts = append(impacts, item)
	}

	return map[string]any{"type": string(entry.Type), "selector": selectorView(entry.Selector), "impact": impacts}
}

// selectorView returns the kind and the match of selector, or nil for no selector.
func selectorView(selector *v1alpha1.EntitySelector) any {
	if selector == nil {
		return nil
	}

	return map[string]any{"kind": selector.Kind, "match": selector.Match}
}

// listView returns the view of each item, or nil for a nil list.
func listView[T any](items []T, view func(T) any) any {
	if items == nil {
		return nil
	}

	views := make([]any, 0, len(items))
	for _, item := range items {
		views = append(views, view(item))
	}

	return views
}

// ReportView returns the report spec of an incident as an override rule reads it: each field, also a zero value.
// NVSentinel: commons/pkg/celevent/celevent.go: BuildEventMap
func ReportView(report *v1alpha1.IncidentReportSpec) (map[string]any, error) {
	measurements := make(map[string]any, len(report.Measurements))

	for key, measurement := range report.Measurements {
		var data any
		if err := json.Unmarshal(measurement.Raw, &data); err != nil {
			return nil, fmt.Errorf("failed to decode the measurement %q: %w", key, err)
		}

		measurements[key] = data
	}

	return map[string]any{
		"node": report.Node, agentKey: report.Agent, reasonKey: report.Reason, "status": string(report.Status),
		"dryRun": report.DryRun, "measurements": measurements,
		"impacts": itemsView(report.Impacts, func(impact v1alpha1.ReportImpact) any {
			return map[string]any{scopeKey: string(impact.Scope), "componentKind": impact.ComponentKind,
				"id": impact.ID, "name": impact.Name, "label": impact.Label}
		}),
		"recoveryLadder": itemsView(report.RecoveryLadder, func(step v1alpha1.RecoveryStep) any {
			return map[string]any{scopeKey: string(step.Scope), "action": step.Action}
		}),
		"validationTests": itemsView(report.ValidationTests, func(test string) any { return test }),
	}, nil
}

// itemsView returns the view of each item, or an empty list for no item.
func itemsView[T any](items []T, view func(T) any) []any {
	views := make([]any, 0, len(items))
	for _, item := range items {
		views = append(views, view(item))
	}

	return views
}
