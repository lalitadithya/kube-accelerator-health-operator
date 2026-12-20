package validation

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The limits of a report.
const (
	// MaxNameLength is the limit of the agent, the entity ID, the entity name and a test name: a DNS subdomain.
	MaxNameLength = 253

	// MaxTokenLength is the limit of the component kind, the action of a step and the key of a measurement.
	MaxTokenLength = 64

	// MaxLabelLength is the limit of the label of a group of entities.
	MaxLabelLength = 381

	// MaxReasonLength is the limit of the reason: the length of the reason of a Kubernetes condition.
	MaxReasonLength = 1024

	// MaxSteps is the maximum number of steps of a recovery ladder.
	MaxSteps = 16

	// MaxTests is the maximum number of validation tests: the limit of the tests of a ValidationRequest.
	MaxTests = 16

	// MaxMeasurements is the maximum number of measurements: the limit of the parameters of a RemediationRequest.
	MaxMeasurements = 32

	// MaxMeasurementBytes is the maximum size of the JSON of one measurement.
	MaxMeasurementBytes = 1024
)

// The values of the enums.
var (
	// statuses are the values of the status of a report.
	statuses = []string{string(v1alpha1.ReportStatusCritical), string(v1alpha1.ReportStatusWarning),
		string(v1alpha1.ReportStatusResolved), string(v1alpha1.ReportStatusInfo)}
	// scopes are the values of a scope.
	scopes = []string{string(v1alpha1.ScopeDevice), string(v1alpha1.ScopeNode), string(v1alpha1.ScopeNodeGroup),
		string(v1alpha1.ScopeNone)}
)

// uuidName is the format of the name of a report: a UUID in lowercase.
var uuidName = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// ValidateIncidentReport checks a new report: a UUID name, no generateName, no resourceVersion, and the spec.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunder
func ValidateIncidentReport(report *v1alpha1.IncidentReport) field.ErrorList {
	allErrs := field.ErrorList{}
	metadata := field.NewPath("metadata")

	if !uuidName.MatchString(report.Name) {
		allErrs = append(allErrs, field.Invalid(metadata.Child("name"), report.Name,
			"must be a UUID in lowercase: leave the name empty, and the apiserver sets one"))
	}

	if report.GenerateName != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("generateName"),
			"the name is a UUID: leave the name empty, and the apiserver sets one"))
	}

	if report.ResourceVersion != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("resourceVersion"),
			"must be empty in a create"))
	}

	return append(allErrs, validateSpec(&report.Spec, field.NewPath("spec"))...)
}

// validateSpec checks the spec of a report.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunderSpec
func validateSpec(spec *v1alpha1.IncidentReportSpec, path *field.Path) field.ErrorList {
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

// validateImpact checks the impact of a report: the scope, the lengths, one identifier at most, and the node name.
func validateImpact(impact *v1alpha1.ReportImpact, path *field.Path) field.ErrorList {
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

// validateRecoveryLadder checks each step of a recovery ladder: its scope and its action are required.
func validateRecoveryLadder(ladder []v1alpha1.RecoveryStep, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if len(ladder) > MaxSteps {
		allErrs = append(allErrs, field.TooMany(path, len(ladder), MaxSteps))
	}

	for i := range ladder {
		step := path.Index(i)
		allErrs = append(allErrs, oneOf(string(ladder[i].Scope), scopes, step.Child("scope"))...)

		if ladder[i].Action == "" {
			allErrs = append(allErrs, field.Required(step.Child("action"), "the recovery action of the step"))
		}

		allErrs = append(allErrs, maxLength(ladder[i].Action, MaxTokenLength, step.Child("action"))...)
	}

	return allErrs
}

// validateMeasurements checks the measurements of a report, in the order of their keys.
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

// oneOf checks the enum at path: it is required, and it has one of the values.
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
