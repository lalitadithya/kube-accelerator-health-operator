package celrule

import (
	"encoding/json"
	"fmt"

	apiservercel "k8s.io/apiserver/pkg/cel"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The types of the views: a rule that reads a field that its view lacks, or a value of another type, does not compile.
var (
	// selectorType is the view of an entity selector: its kind and its match.
	selectorType = objectType("celrule.Selector", map[string]*apiservercel.DeclType{
		"kind":  apiservercel.StringType,
		"match": apiservercel.StringType,
	})
	// stepType is the view of a recovery step: its scope and its action.
	stepType = objectType("celrule.RecoveryStep", map[string]*apiservercel.DeclType{
		scopeKey: apiservercel.StringType,
		"action": apiservercel.StringType,
	})
	// impactType is the view of an impact of an entry.
	impactType = objectType("celrule.Impact", map[string]*apiservercel.DeclType{
		entityKey:          selectorType,
		reasonKey:          apiservercel.StringType,
		agentKey:           apiservercel.StringType,
		"resolved":         apiservercel.BoolType,
		recoveryLadderKey:  apiservercel.NewListType(stepType, unboundedSize),
		validationTestsKey: apiservercel.NewListType(apiservercel.StringType, unboundedSize),
	})
	// reportImpactType is the view of an impact of a report.
	reportImpactType = objectType("celrule.ReportImpact", map[string]*apiservercel.DeclType{
		scopeKey:        apiservercel.StringType,
		"componentKind": apiservercel.StringType,
		"id":            apiservercel.StringType,
		"name":          apiservercel.StringType,
		"label":         apiservercel.StringType,
	})
	// viewTypes are the types of the variables with a view: an entry of an Incident, and the report of an incident.
	viewTypes = map[string]*apiservercel.DeclType{
		IncidentVar: objectType("celrule.Incident", map[string]*apiservercel.DeclType{
			typeKey:     apiservercel.StringType,
			selectorKey: selectorType,
			impactKey:   apiservercel.NewListType(impactType, unboundedSize),
		}),
		ReportVar: objectType("celrule.Report", map[string]*apiservercel.DeclType{
			"node":             apiservercel.StringType,
			agentKey:           apiservercel.StringType,
			reasonKey:          apiservercel.StringType,
			"status":           apiservercel.StringType,
			"dryRun":           apiservercel.BoolType,
			"measurements":     apiservercel.NewMapType(apiservercel.StringType, apiservercel.DynType, unboundedSize),
			"impacts":          apiservercel.NewListType(reportImpactType, unboundedSize),
			recoveryLadderKey:  apiservercel.NewListType(stepType, unboundedSize),
			validationTestsKey: apiservercel.NewListType(apiservercel.StringType, unboundedSize),
		}),
	}
)

// objectType returns the object type name with fields: a name with the prefix celrule is no field path of a rule.
func objectType(name string, fields map[string]*apiservercel.DeclType) *apiservercel.DeclType {
	declFields := make(map[string]*apiservercel.DeclField, len(fields))

	for fieldName, fieldType := range fields {
		declFields[fieldName] = apiservercel.NewDeclField(fieldName, fieldType, false, nil, nil)
	}

	return apiservercel.NewObjectType(name, declFields)
}

// entryView returns entry as a rule reads it: each field under its JSON name, also a zero value.
// NVSentinel: commons/pkg/celrule/roundtrip.go: RoundTrip
func entryView(entry *incidentv1alpha1.IncidentEntry) map[string]any {
	impacts := make([]any, 0, len(entry.Impact))

	for _, impact := range entry.Impact {
		item := map[string]any{
			entityKey:          nil,
			reasonKey:          impact.Reason,
			agentKey:           impact.Agent,
			"resolved":         impact.Resolved,
			recoveryLadderKey:  nil,
			validationTestsKey: nil,
		}

		if device, ok := incidentv1alpha1.SelectorOf(impact.Entity); ok {
			item[entityKey] = selectorView(&device)
		}

		if impact.RecoveryLadder != nil {
			item[recoveryLadderKey] = ladderView(impact.RecoveryLadder)
		}

		if impact.ValidationTests != nil {
			item[validationTestsKey] = testsView(impact.ValidationTests)
		}

		impacts = append(impacts, item)
	}

	return map[string]any{
		typeKey:     string(entry.Type),
		selectorKey: selectorView(entry.Selector),
		impactKey:   impacts,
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
		"node":             report.Node,
		agentKey:           report.Agent,
		reasonKey:          report.Reason,
		"status":           string(report.Status),
		"dryRun":           report.DryRun,
		"measurements":     measurements,
		"impacts":          reportImpactsView(report.Impacts),
		recoveryLadderKey:  ladderView(report.RecoveryLadder),
		validationTestsKey: testsView(report.ValidationTests),
	}, nil
}
