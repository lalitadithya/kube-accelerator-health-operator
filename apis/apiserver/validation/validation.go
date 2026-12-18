// Package validation checks the IncidentReports that the apiserver accepts.
// The apiserver has no admission, so its storage does all the checks.
package validation

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// The limits of a report. The apiserver keeps each report in memory, so the
// limits keep the spec of a report below about 45 KiB. A writer can check its
// reports against them before it sends them. The lengths are in bytes.
const (
	// MaxNameLength is the length of a DNS subdomain: the longest name of a
	// Kubernetes object. It applies to the agent, to the ID and the name of
	// the entity, and to each validation test.
	MaxNameLength = 253

	// MaxTokenLength is the length of the recoveryAction of a
	// RemediationRequest. It applies to the component kind, to each suggested
	// action, and to the key of each measurement.
	MaxTokenLength = 64

	// MaxLabelLength is the length of a label of a group of entities: a key of
	// 317 bytes, "=", and a value of 63 bytes, as for a QuarantineLabel.
	MaxLabelLength = 381

	// MaxReasonLength is the length of the reason of a Kubernetes condition.
	MaxReasonLength = 1024

	// MaxSteps is the maximum number of steps of a recovery ladder. A ladder
	// has few steps, such as a reset of a GPU and then a reboot.
	MaxSteps = 16

	// MaxTests is the maximum number of validation tests: the limit of the
	// tests of a ValidationRequest.
	MaxTests = 16

	// MaxMeasurements is the maximum number of measurements: the limit of the
	// parameters of a RemediationRequest.
	MaxMeasurements = 32

	// MaxMeasurementBytes is the size of the JSON of one measurement: the
	// limit of the message of a node condition of the router.
	MaxMeasurementBytes = 1024
)

// The values of the enums.
var (
	statuses = []string{string(apiserver.IncidentStatusCritical), string(apiserver.IncidentStatusWarning),
		string(apiserver.IncidentStatusResolved)}
	scopes = []string{string(apiserver.ScopeDevice), string(apiserver.ScopeNode), string(apiserver.ScopeNodeGroup),
		string(apiserver.ScopeNone)}
)

// ValidateIncidentReport checks a new report. The storage sets the annotation
// HashAnnotation before the check. The name must be the first
// v1alpha1.NameLength characters of that hash. The report must have no
// generateName and no resourceVersion: the apiserver sets them.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunder
func ValidateIncidentReport(report *apiserver.IncidentReport) field.ErrorList {
	allErrs := field.ErrorList{}
	metadata := field.NewPath("metadata")

	if hash := report.Annotations[v1alpha1.HashAnnotation]; len(hash) >= v1alpha1.NameLength &&
		report.Name != hash[:v1alpha1.NameLength] {
		allErrs = append(allErrs, field.Invalid(metadata.Child("name"), report.Name, fmt.Sprintf(
			"must be %s, the hash of the spec with no startTime: leave the name empty, and the apiserver sets it",
			hash[:v1alpha1.NameLength])))
	}

	if report.GenerateName != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("generateName"),
			"the apiserver sets the name to the hash of the spec, so that a heartbeat gets the name of its report"))
	}

	if report.ResourceVersion != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("resourceVersion"),
			"must be empty in a create: the apiserver sets it"))
	}

	return append(allErrs, validateSpec(&report.Spec, field.NewPath("spec"))...)
}

// validateSpec checks the spec of a report. The agent, the status and the
// scope of the impact are required. The lists are optional, but each item of
// a list must be complete.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunderSpec
func validateSpec(spec *apiserver.IncidentReportSpec, path *field.Path) field.ErrorList {
	allErrs := validateImpact(&spec.Impact, path.Child("impact"))

	if spec.Agent == "" {
		allErrs = append(allErrs, field.Required(path.Child("agent"), "the name of the agent that reports the incident"))
	}

	allErrs = append(allErrs, maxLength(spec.Agent, MaxNameLength, path.Child("agent"))...)
	allErrs = append(allErrs, maxLength(spec.Reason, MaxReasonLength, path.Child("reason"))...)
	allErrs = append(allErrs, oneOf(string(spec.Status), statuses, path.Child("status"))...)
	allErrs = append(allErrs, validateRecoveryLadder(spec.RecoveryLadder, path.Child("recoveryLadder"))...)
	allErrs = append(allErrs, validateMeasurements(spec.Measurements, path.Child("measurements"))...)

	return append(allErrs, validateTests(spec.ValidationTests, path.Child("validationTests"))...)
}

// validateImpact checks the impact of a report. At most one of id, name and
// label identifies the entity, as the oneof of the incident gRPC API. The node
// must be a node name, as the router requires.
func validateImpact(impact *apiserver.Impact, path *field.Path) field.ErrorList {
	allErrs := oneOf(string(impact.Scope), scopes, path.Child("scope"))
	allErrs = append(allErrs, maxLength(impact.ComponentKind, MaxTokenLength, path.Child("componentKind"))...)
	allErrs = append(allErrs, maxLength(impact.ID, MaxNameLength, path.Child("id"))...)
	allErrs = append(allErrs, maxLength(impact.Name, MaxNameLength, path.Child("name"))...)
	allErrs = append(allErrs, maxLength(impact.Label, MaxLabelLength, path.Child("label"))...)

	first := ""

	for _, identifier := range []struct{ name, value string }{{"id", impact.ID}, {"name", impact.Name},
		{"label", impact.Label}} {
		switch {
		case identifier.value == "":
		case first == "":
			first = identifier.name
		default:
			allErrs = append(allErrs, field.Forbidden(path.Child(identifier.name), fmt.Sprintf(
				"may not be set with %s: at most one of id, name and label identifies the entity", first)))
		}
	}

	if impact.Node != "" {
		for _, msg := range validation.IsDNS1123Subdomain(impact.Node) {
			allErrs = append(allErrs, field.Invalid(path.Child("node"), impact.Node, msg))
		}
	}

	return allErrs
}

// validateRecoveryLadder checks each step of a recovery ladder: its scope and
// its action are required.
func validateRecoveryLadder(ladder []apiserver.RecoveryStep, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(ladder) > MaxSteps {
		allErrs = append(allErrs, field.TooMany(path, len(ladder), MaxSteps))
	}

	for i := range ladder {
		step := path.Index(i)
		allErrs = append(allErrs, oneOf(string(ladder[i].Scope), scopes, step.Child("scope"))...)

		if ladder[i].SuggestedAction == "" {
			allErrs = append(allErrs, field.Required(step.Child("suggestedAction"), "the recovery action of the step"))
		}

		allErrs = append(allErrs, maxLength(ladder[i].SuggestedAction, MaxTokenLength,
			step.Child("suggestedAction"))...)
	}

	return allErrs
}

// validateMeasurements checks the measurements of a report, in the order of
// their keys. Each value is a google.protobuf.Any in its JSON form: a JSON
// object with a @type.
func validateMeasurements(measurements map[string]runtime.RawExtension, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(measurements) > MaxMeasurements {
		allErrs = append(allErrs, field.TooMany(path, len(measurements), MaxMeasurements))
	}

	for _, key := range slices.Sorted(maps.Keys(measurements)) {
		if key == "" || len(key) > MaxTokenLength {
			allErrs = append(allErrs, field.Invalid(path, key, fmt.Sprintf(
				"the key of a measurement must have 1 to %d bytes", MaxTokenLength)))
		}

		value := measurements[key].Raw
		if len(value) > MaxMeasurementBytes {
			allErrs = append(allErrs, field.TooLong(path.Key(key), "", MaxMeasurementBytes))
			continue
		}

		var object map[string]json.RawMessage
		if err := json.Unmarshal(value, &object); err != nil || object == nil {
			allErrs = append(allErrs, field.Invalid(path.Key(key), string(value),
				"must be a JSON object: a google.protobuf.Any in its JSON form"))

			continue
		}

		var typeURL string
		if err := json.Unmarshal(object["@type"], &typeURL); err != nil || typeURL == "" {
			allErrs = append(allErrs, field.Required(path.Key(key).Child("@type"),
				"a string: the type URL of the message of the google.protobuf.Any"))
		}
	}

	return allErrs
}

// validateTests checks the names of the validation tests.
func validateTests(tests []string, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(tests) > MaxTests {
		allErrs = append(allErrs, field.TooMany(path, len(tests), MaxTests))
	}

	for i, test := range tests {
		if test == "" {
			allErrs = append(allErrs, field.Required(path.Index(i), "the name of a ValidationTest"))
		}

		allErrs = append(allErrs, maxLength(test, MaxNameLength, path.Index(i))...)
	}

	return allErrs
}

// oneOf checks the enum at path: it is required, and it has one of the
// values.
func oneOf(value string, values []string, path *field.Path) field.ErrorList {
	switch {
	case value == "":
		return field.ErrorList{field.Required(path, "")}
	case !slices.Contains(values, value):
		return field.ErrorList{field.NotSupported(path, value, values)}
	default:
		return nil
	}
}

// maxLength checks that the string at path has at most limit bytes.
func maxLength(value string, limit int, path *field.Path) field.ErrorList {
	if len(value) > limit {
		return field.ErrorList{field.TooLong(path, "", limit)}
	}

	return nil
}
