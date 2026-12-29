package validation

import (
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The limits of a report.
const (
	// MaxNameLength is the limit of the node, the entity ID, the entity name and a test name: a DNS subdomain.
	MaxNameLength = 253

	// MaxAgentLength is the limit of the agent: namespace/name of the service account of its token.
	MaxAgentLength = 128

	// MaxTokenLength is the limit of the component kind, the action of a step and the key of a measurement.
	MaxTokenLength = 64

	// MaxLabelLength is the limit of the label of a group of entities.
	MaxLabelLength = 381

	// MaxReasonLength is the limit of the reason of an incident, in PascalCase.
	MaxReasonLength = 32

	// MaxReportImpacts is the maximum number of entities of a report.
	MaxReportImpacts = 64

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
	statuses = []string{
		string(incidentv1alpha1.ReportStatusCritical),
		string(incidentv1alpha1.ReportStatusWarning),
		string(incidentv1alpha1.ReportStatusResolved),
		string(incidentv1alpha1.ReportStatusInfo),
	}

	// scopes are the values of a scope.
	scopes = []string{
		string(incidentv1alpha1.ScopeDevice),
		string(incidentv1alpha1.ScopeNode),
		string(incidentv1alpha1.ScopeNodeGroup),
	}
)

// pascalCase is the format of a reason: PascalCase, letters and digits.
var pascalCase = regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)

// lowercase is the format of a component kind and of the kind of a device: lowercase letters only, such as gpu.
var lowercase = regexp.MustCompile(`^[a-z]+$`)

// uuidV7Name is the format of the name of a report: a UUIDv7 in lowercase, which sorts by its time.
var uuidV7Name = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// ValidateIncidentReport checks a new report: a UUIDv7 name, no generateName, no resourceVersion, and the spec.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunder
func ValidateIncidentReport(report *incidentv1alpha1.IncidentReport) field.ErrorList {
	allErrs := field.ErrorList{}
	metadata := field.NewPath("metadata")

	if !uuidV7Name.MatchString(report.Name) {
		allErrs = append(allErrs, field.Invalid(metadata.Child("name"), report.Name, "must be a UUIDv7 in lowercase"))
	}

	if report.GenerateName != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("generateName"), "the apiserver sets the name"))
	}

	if report.ResourceVersion != "" {
		allErrs = append(allErrs, field.Forbidden(metadata.Child("resourceVersion"), "must be empty in a create"))
	}

	return append(allErrs, validateSpec(&report.Spec, field.NewPath("spec"))...)
}

// validateSpec checks the spec of a report.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apis/wardle/validation/validation.go: ValidateFlunderSpec
func validateSpec(spec *incidentv1alpha1.IncidentReportSpec, path *field.Path) field.ErrorList {
	allErrs := validateNode(spec.Node, path.Child("node"))
	allErrs = append(allErrs, validateAgent(spec.Agent, path.Child("agent"))...)
	allErrs = append(allErrs, validateReasonName(spec.Reason, path.Child("reason"))...)
	allErrs = append(allErrs, oneOf(string(spec.Status), statuses, path.Child("status"))...)

	allErrs = append(allErrs, validateImpacts(spec.Impacts, path.Child("impacts"))...)

	allErrs = append(allErrs, validateRecoveryLadder(spec.RecoveryLadder, path.Child("recoveryLadder"))...)
	allErrs = append(allErrs, validateDeviceSteps(spec, path.Child("recoveryLadder"))...)
	allErrs = append(allErrs, validateMeasurements(spec.Measurements, path.Child("measurements"))...)

	return append(allErrs, validateTests(spec.ValidationTests, path.Child("validationTests"))...)
}

// validateImpacts checks the impacts of a report, or returns only the error of more than MaxReportImpacts.
func validateImpacts(impacts []incidentv1alpha1.ReportImpact, path *field.Path) field.ErrorList {
	if len(impacts) > MaxReportImpacts {
		return field.ErrorList{field.TooMany(path, len(impacts), MaxReportImpacts)}
	}

	allErrs := field.ErrorList{}

	for i := range impacts {
		allErrs = append(allErrs, validateImpact(&impacts[i], path.Index(i))...)
	}

	return allErrs
}

// validateImpact checks the impact of a report: the scope, the kind in lowercase, the lengths, one identifier at most.
func validateImpact(impact *incidentv1alpha1.ReportImpact, path *field.Path) field.ErrorList {
	allErrs := oneOf(string(impact.Scope), scopes, path.Child("scope"))
	allErrs = append(allErrs, validateKind(impact.ComponentKind, path.Child("componentKind"))...)
	allErrs = append(allErrs, maxLength(impact.ID, MaxNameLength, path.Child("id"))...)
	allErrs = append(allErrs, maxLength(impact.Name, MaxNameLength, path.Child("name"))...)
	allErrs = append(allErrs, maxLength(impact.Label, MaxLabelLength, path.Child("label"))...)

	identifiers := []struct {
		name  string
		value string
	}{
		{name: "id", value: impact.ID},
		{name: "name", value: impact.Name},
		{name: "label", value: impact.Label},
	}

	firstIdentifier := ""

	for _, identifier := range identifiers {
		if identifier.value == "" {
			continue
		}

		if firstIdentifier == "" {
			firstIdentifier = identifier.name

			continue
		}

		allErrs = append(allErrs, field.Forbidden(
			path.Child(identifier.name),
			fmt.Sprintf("may not be set with %s: at most one of id, name and label identifies the entity", firstIdentifier),
		))
	}

	return allErrs
}

// validateKind checks a component kind: lowercase letters only, with at most MaxTokenLength of them.
func validateKind(kind string, path *field.Path) field.ErrorList {
	switch {
	case kind == "":
		return field.ErrorList{field.Required(path, "the kind of the entity in lowercase letters, such as gpu")}
	case len(kind) > MaxTokenLength:
		return field.ErrorList{field.TooLong(path, "", MaxTokenLength)}
	case !lowercase.MatchString(kind):
		return field.ErrorList{field.Invalid(path, kind, "must have lowercase letters only, such as gpu")}
	}

	return nil
}

// validateNode checks the node of a report: a name of a Node is required.
func validateNode(nodeName string, path *field.Path) field.ErrorList {
	if nodeName == "" {
		return field.ErrorList{field.Required(path, "the node of the call")}
	}

	allErrs := field.ErrorList{}
	for _, msg := range validation.IsDNS1123Subdomain(nodeName) {
		allErrs = append(allErrs, field.Invalid(path, nodeName, msg))
	}

	return allErrs
}

// validateAgent checks an agent: namespace/name of a service account, with at most MaxAgentLength bytes.
func validateAgent(agent string, path *field.Path) field.ErrorList {
	namespace, name, hasSlash := strings.Cut(agent, "/")
	validNamespace := len(validation.IsDNS1123Label(namespace)) == 0
	validName := len(validation.IsDNS1123Subdomain(name)) == 0

	switch {
	case agent == "":
		return field.ErrorList{field.Required(path, "the service account of the agent, as namespace/name")}
	case len(agent) > MaxAgentLength:
		return field.ErrorList{field.TooLong(path, "", MaxAgentLength)}
	case !hasSlash || !validNamespace || !validName:
		return field.ErrorList{field.Invalid(path, agent, "must be namespace/name of a service account")}
	}

	return nil
}

// validateReasonName checks a reason: PascalCase, with at most MaxReasonLength characters.
func validateReasonName(reason string, path *field.Path) field.ErrorList {
	switch {
	case reason == "":
		return field.ErrorList{field.Required(path, "the reason of the incident, in PascalCase")}
	case len(reason) > MaxReasonLength:
		return field.ErrorList{field.TooLong(path, "", MaxReasonLength)}
	case !pascalCase.MatchString(reason):
		return field.ErrorList{field.Invalid(path, reason, "must be PascalCase: letters and digits, the first in upper case")}
	}

	return nil
}

// validateRecoveryLadder checks each step of a ladder, its scope and an action that names its requests, up to MaxSteps.
func validateRecoveryLadder(ladder []incidentv1alpha1.RecoveryStep, path *field.Path) field.ErrorList {
	if len(ladder) > MaxSteps {
		return field.ErrorList{field.TooMany(path, len(ladder), MaxSteps)}
	}

	allErrs := field.ErrorList{}

	for i, step := range ladder {
		stepPath := path.Index(i)
		allErrs = append(allErrs, oneOf(string(step.Scope), scopes, stepPath.Child("scope"))...)

		if step.Action == "" {
			allErrs = append(allErrs, field.Required(stepPath.Child("action"), "the recovery action of the step"))

			continue
		}

		allErrs = append(allErrs, maxLength(step.Action, MaxTokenLength, stepPath.Child("action"))...)

		for _, message := range validation.IsDNS1123Subdomain(incidentv1alpha1.ActionDNSName(step.Action)) {
			allErrs = append(allErrs, field.Invalid(
				stepPath.Child("action"),
				step.Action,
				"gives no valid name to the requests of the step, in lower case with - for _: "+message,
			))
		}
	}

	return allErrs
}

// validateDeviceSteps refuses a step on a device in a report with an impact on the node: it has no device to act on.
func validateDeviceSteps(spec *incidentv1alpha1.IncidentReportSpec, path *field.Path) field.ErrorList {
	nodeImpact := slices.ContainsFunc(spec.Impacts, func(impact incidentv1alpha1.ReportImpact) bool {
		return impact.Scope == incidentv1alpha1.ScopeNode
	})
	if !nodeImpact {
		return nil
	}

	allErrs := field.ErrorList{}

	for i, step := range spec.RecoveryLadder {
		if step.Scope == incidentv1alpha1.ScopeDevice {
			allErrs = append(allErrs, field.Invalid(
				path.Index(i).Child("scope"),
				step.Scope,
				"a report with an impact on the node has no device for a step on a device",
			))
		}
	}

	return allErrs
}

// validateMeasurements checks the measurements of a report in the order of their keys, up to MaxMeasurements.
func validateMeasurements(measurements map[string]runtime.RawExtension, path *field.Path) field.ErrorList {
	if len(measurements) > MaxMeasurements {
		return field.ErrorList{field.TooMany(path, len(measurements), MaxMeasurements)}
	}

	allErrs := field.ErrorList{}

	for _, key := range slices.Sorted(maps.Keys(measurements)) {
		if key == "" || len(key) > MaxTokenLength {
			allErrs = append(allErrs, field.Invalid(
				path,
				key,
				fmt.Sprintf("the key of a measurement must have 1 to %d bytes", MaxTokenLength),
			))
		}

		keyPath := path.Key(key)

		value := measurements[key].Raw
		if len(value) > MaxMeasurementBytes {
			allErrs = append(allErrs, field.TooLong(keyPath, "", MaxMeasurementBytes))

			continue
		}

		var object map[string]json.RawMessage
		if err := json.Unmarshal(value, &object); err != nil || object == nil {
			allErrs = append(allErrs, field.Invalid(
				keyPath,
				string(value),
				"must be a JSON object: a google.protobuf.Any in its JSON form",
			))

			continue
		}

		var typeURL string
		if err := json.Unmarshal(object["@type"], &typeURL); err != nil || typeURL == "" {
			allErrs = append(allErrs, field.Required(
				keyPath.Child("@type"),
				"a string: the type URL of the message of the google.protobuf.Any",
			))
		}
	}

	return allErrs
}

// validateTests checks the names of the validation tests, up to MaxTests.
func validateTests(tests []string, path *field.Path) field.ErrorList {
	if len(tests) > MaxTests {
		return field.ErrorList{field.TooMany(path, len(tests), MaxTests)}
	}

	allErrs := field.ErrorList{}

	for i, test := range tests {
		testPath := path.Index(i)

		if test == "" {
			allErrs = append(allErrs, field.Required(testPath, "the name of a ValidationTest"))
		}

		allErrs = append(allErrs, maxLength(test, MaxNameLength, testPath)...)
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
