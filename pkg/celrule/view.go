package celrule

import (
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// failureView returns the failure of entry as a rule reads it: each field under its JSON name, also a zero value.
// NVSentinel: commons/pkg/celrule/roundtrip.go: RoundTrip
func failureView(entry *v1alpha1.IncidentEntry) map[string]any {
	impacts := make([]any, 0, len(entry.Impact))

	for _, impact := range entry.Impact {
		item := map[string]any{"entity": nil, "reason": impact.Reason, "agent": "", "resolved": impact.Resolved,
			"autoResolveOnValidation": impact.AutoResolveOnValidation,
			"recoveryLadder": listView(impact.RecoveryLadder, func(step v1alpha1.RecoveryStep) any {
				return map[string]any{"scope": string(step.Scope), "action": step.Action}
			}),
			"validationTests": listView(impact.ValidationTests, func(test string) any { return test }),
		}

		if device, ok := v1alpha1.SelectorOf(impact.Entity); ok {
			item["entity"] = selectorView(&device)
		}

		if agent, reason, ok := v1alpha1.SplitReason(impact.Reason); ok {
			item["agent"], item["reason"] = agent, reason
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
