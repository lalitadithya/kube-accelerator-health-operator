package convert

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/anypb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"

	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

// IncidentReport returns the IncidentReport of an incident with a new UUID name, or the error of its validation.
func IncidentReport(incident *incidentv1.Incident) (*v1alpha1.IncidentReport, error) {
	spec, err := IncidentReportSpec(incident)
	if err != nil {
		return nil, err
	}

	report := &v1alpha1.IncidentReport{ObjectMeta: metav1.ObjectMeta{Name: string(uuid.NewUUID())}, Spec: spec}

	if errs := validation.ValidateIncidentReport(report); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}

	return report, nil
}

// IncidentReportSpec returns the spec of the IncidentReport of an incident, or the error of a field that is not valid.
func IncidentReportSpec(incident *incidentv1.Incident) (v1alpha1.IncidentReportSpec, error) {
	impact := incident.GetImpact()
	spec := v1alpha1.IncidentReportSpec{
		Impact: v1alpha1.ReportImpact{
			Scope:         v1alpha1.ScopeType(impact.GetScope().String()),
			ComponentKind: impact.GetComponentKind(),
			ID:            impact.GetId(),
			Name:          impact.GetName(),
			Label:         impact.GetLabel(),
			Node:          impact.GetNode(),
		},
		Agent:           incident.GetAgent(),
		Reason:          incident.GetReason(),
		Status:          v1alpha1.ReportStatus(incident.GetStatus().String()),
		DryRun:          incident.GetDryRun(),
		RecoveryLadder:  RecoveryLadder(incident.GetRecoveryLadder()),
		ValidationTests: slices.Clone(incident.GetValidationTests()),
	}

	var err error
	if spec.Measurements, err = measurements(incident.GetMeasurements()); err != nil {
		return v1alpha1.IncidentReportSpec{}, err
	}

	if start := incident.GetStartTimestampUtc(); start != nil {
		if err := start.CheckValid(); err != nil {
			return v1alpha1.IncidentReportSpec{}, fmt.Errorf("start_timestamp_utc: %w", err)
		}

		startTime := metav1.NewTime(start.AsTime())
		spec.StartTime = &startTime
	}

	return spec, nil
}

// RecoveryLadder returns the recovery steps of an incident in the form of the API types, in order, or nil for none.
func RecoveryLadder(steps []*incidentv1.RecoveryStep) []v1alpha1.RecoveryStep {
	var ladder []v1alpha1.RecoveryStep

	for _, step := range steps {
		ladder = append(ladder, v1alpha1.RecoveryStep{
			Scope:  v1alpha1.ScopeType(step.GetScope().String()),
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
			return nil, fmt.Errorf("measurement %q: %w", key, err)
		}

		var compact bytes.Buffer
		if err := json.Compact(&compact, value); err != nil {
			return nil, fmt.Errorf("measurement %q: %w", key, err)
		}

		raw[key] = runtime.RawExtension{Raw: compact.Bytes()}
	}

	return raw, nil
}
