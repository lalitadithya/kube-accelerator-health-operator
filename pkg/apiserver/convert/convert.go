package convert

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"

	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

// IncidentReport returns the IncidentReport of an incident of the agent for the node with a UUIDv7 name, or its error.
func IncidentReport(nodeName, agent string, incident *incidentv1.Incident) (*incidentv1alpha1.IncidentReport, error) {
	spec, err := IncidentReportSpec(nodeName, agent, incident)
	if err != nil {
		return nil, fmt.Errorf("failed to build the spec of the IncidentReport: %w", err)
	}

	name, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("failed to make the name of the IncidentReport: %w", err)
	}

	report := &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: name.String()},
		Spec:       spec,
	}

	if errs := incidentvalidation.ValidateIncidentReport(report); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}

	return report, nil
}

// IncidentReportSpec returns the report spec of an incident of the agent for the node, or the error of a measurement.
func IncidentReportSpec(
	nodeName string,
	agent string,
	incident *incidentv1.Incident,
) (incidentv1alpha1.IncidentReportSpec, error) {
	spec := incidentv1alpha1.IncidentReportSpec{
		Node:            nodeName,
		Agent:           agent,
		Reason:          incident.GetReason(),
		Status:          incidentv1alpha1.ReportStatus(incident.GetStatus().String()),
		DryRun:          incident.GetDryRun(),
		RecoveryLadder:  RecoveryLadder(incident.GetRemediationLadder()),
		ValidationTests: slices.Clone(incident.GetValidationTests()),
	}

	for _, impact := range incident.GetImpact() {
		spec.Impacts = append(spec.Impacts, incidentv1alpha1.ReportImpact{
			Scope:         incidentv1alpha1.ScopeType(impact.GetScope().String()),
			ComponentKind: impact.GetComponentKind(),
			ID:            impact.GetId(),
			Name:          impact.GetName(),
			Label:         impact.GetLabel(),
		})
	}

	var err error
	if spec.Measurements, err = measurements(incident.GetMeasurements()); err != nil {
		return incidentv1alpha1.IncidentReportSpec{}, fmt.Errorf("failed to convert the measurements: %w", err)
	}

	return spec, nil
}

// Identifier returns the identifier of an impact: its ID, its name or its label, from the oneof, or empty with none.
func Identifier(impact *incidentv1.Impact) string {
	switch id := impact.GetIdentifier().(type) {
	case *incidentv1.Impact_Id:
		return id.Id
	case *incidentv1.Impact_Name:
		return id.Name
	case *incidentv1.Impact_Label:
		return id.Label
	default:
		return ""
	}
}

// Entity returns the entity of an impact of a call for the node: the node for the scope NODE, else the device.
func Entity(nodeName string, impact *incidentv1.Impact) incidentv1alpha1.EntitySelector {
	if impact.GetScope() == incidentv1.ScopeType_NODE {
		return incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: nodeName}
	}

	return incidentv1alpha1.EntitySelector{Kind: impact.GetComponentKind(), Match: Identifier(impact)}
}

// RecoveryLadder returns the recovery ladder of an incident as the API types, in order, or nil for none.
func RecoveryLadder(remediationLadder []*incidentv1.RemediationStep) []incidentv1alpha1.RecoveryStep {
	var ladder []incidentv1alpha1.RecoveryStep

	for _, step := range remediationLadder {
		ladder = append(ladder, incidentv1alpha1.RecoveryStep{
			Scope:  incidentv1alpha1.ScopeType(step.GetScope().String()),
			Action: step.GetSuggestedAction(),
		})
	}

	return ladder
}

// measurements returns the JSON form of each measurement with no whitespace, or nil for none.
func measurements(values map[string]*anypb.Any) (map[string]runtime.RawExtension, error) {
	if len(values) == 0 {
		return nil, nil
	}

	raw := make(map[string]runtime.RawExtension, len(values))

	for _, key := range slices.Sorted(maps.Keys(values)) {
		value, err := protojson.Marshal(values[key])
		if err != nil {
			return nil, fmt.Errorf("failed to marshal the measurement %q: %w", key, err)
		}

		var compact bytes.Buffer
		if err := json.Compact(&compact, value); err != nil {
			return nil, fmt.Errorf("failed to compact the JSON of the measurement %q: %w", key, err)
		}

		raw[key] = runtime.RawExtension{Raw: compact.Bytes()}
	}

	return raw, nil
}
