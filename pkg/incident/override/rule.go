package override

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// rule is an override rule, compiled.
// NVSentinel: platform-connectors/pkg/transformers/overrides/cel.go: compiledRule
type rule struct {
	// name is the name of the rule.
	name string
	// when is the compiled when expression.
	when *celrule.ReportRule
	// override holds the fields that the rule sets.
	override incidentv1alpha1.IncidentOverride
}

// apply returns a copy of the incident with the fields of the rule, or false when the rule changes no field.
// NVSentinel: platform-connectors/pkg/transformers/overrides/transformer.go: Processor.applyOverride
func (r *rule) apply(
	ctx context.Context,
	incident *incidentv1.Incident,
	report *incidentv1alpha1.IncidentReportSpec,
) (*incidentv1.Incident, bool) {
	logger := klog.FromContext(ctx)
	statusChanged := r.override.Status != "" && r.override.Status != report.Status
	ladderChanged := r.override.RecoveryLadder != nil && !slices.Equal(r.override.RecoveryLadder, report.RecoveryLadder)

	if !statusChanged && !ladderChanged {
		logger.V(4).Info("The override rule matched the incident, and changes no field",
			"rule", r.name,
			"incident", incident.GetReason())

		return nil, false
	}

	overridden := proto.CloneOf(incident)

	if statusChanged {
		overridden.Status = incidentv1.IncidentStatus(incidentv1.IncidentStatus_value[string(r.override.Status)])
		overridesApplied.WithLabelValues(r.name, fieldStatus).Inc()
	}

	if ladderChanged {
		overridden.RemediationLadder = remediationLadder(r.override.RecoveryLadder)
		overridesApplied.WithLabelValues(r.name, fieldRecoveryLadder).Inc()
	}

	logger.V(2).Info("Overrode the incident",
		"rule", r.name,
		"incident", incident.GetReason(),
		"originalStatus", report.Status,
		"status", overridden.GetStatus().String(),
		"originalRecoveryLadder", report.RecoveryLadder,
		"recoveryLadder", convert.RecoveryLadder(overridden.GetRemediationLadder()))

	return overridden, true
}
