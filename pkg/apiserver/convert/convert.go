// Package convert converts the incidents of the incident gRPC API to the types
// of the API: the IncidentReports, and the recovery ladders of the Incidents.
// The incident service uses it. Each other writer of reports can use it too,
// so that its reports get the names that the reports of the service get.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"

	// The JSON form of a google.protobuf.Any needs the type of its message.
	// These imports add the well-known types of measurements, such as
	// Int64Value, Struct and Duration, to the registry of the types.
	_ "google.golang.org/protobuf/types/known/durationpb"
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

// IncidentReport returns the IncidentReport of an incident, with its name and
// the annotation of its hash. It checks the report with the validation of the
// apiserver. The error tells of an incident with no valid report.
func IncidentReport(incident *incidentv1.Incident) (*v1alpha1.IncidentReport, error) {
	spec, err := IncidentReportSpec(incident)
	if err != nil {
		return nil, err
	}

	report := &v1alpha1.IncidentReport{Spec: spec}
	if err := report.SetHashName(); err != nil {
		return nil, err
	}

	if errs := validation.ValidateIncidentReport(report); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}

	return report, nil
}

// IncidentReportSpec returns the spec of the IncidentReport of an incident,
// field by field. The enums keep the names of the gRPC API, also for a value
// of proto3 that is not set: an incident with no status is CRITICAL. The
// oneof identifier of the impact gives one of id, name and label.
//
// Each measurement is the JSON form of its google.protobuf.Any, with no
// whitespace. The JSON form needs the type of the message of the Any: the
// program must know the type. The error tells of a measurement of an unknown
// type or with bad data, and of a start time that is not valid.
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
		// The JSON of a metav1.Time has a year from 0 to 9999.
		if err := start.CheckValid(); err != nil {
			return v1alpha1.IncidentReportSpec{}, fmt.Errorf("start_timestamp_utc: %w", err)
		}

		startTime := metav1.NewTime(start.AsTime())
		spec.StartTime = &startTime
	}

	return spec, nil
}

// RecoveryLadder returns the recovery steps of an incident, in order, or nil
// for none. The Incident and the IncidentReport keep the steps in this form.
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

// measurements returns the JSON form of each measurement, in the order of the
// keys. protojson adds random whitespace to its output, so that no program
// depends on its bytes. Compact removes it, so the size of a measurement does
// not change from one program to another.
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
