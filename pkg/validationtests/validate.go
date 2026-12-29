package validationtests

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/objectmeta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The defaults of a ValidationTest.
const (
	// defaultMinimumNodesPerBatch is the smallest number of nodes in one run of a test that sets none.
	defaultMinimumNodesPerBatch = 1
	// defaultTimeout is the longest time of one attempt of a test that sets none.
	defaultTimeout = 30 * time.Minute
)

// The limits of the fields of a ValidationTest.
const (
	// maxPluginLength is the most characters of plugin: a DNS subdomain.
	maxPluginLength = 253
	// maxNodesPathLength is the most characters of nodesPath.
	maxNodesPathLength = 256
	// maxConditionTypeLength is the most characters of the type of a condition: a qualified name.
	maxConditionTypeLength = 316
	// maxPassIfLength is the most characters of passIf.
	maxPassIfLength = 4096
	// maxRetries is the most retries of a failed attempt.
	maxRetries = 10
	// minTimeout is the shortest timeout of an attempt, so that each attempt has an end.
	minTimeout = time.Second
)

// nodesPathFormat is the format of nodesPath: a field under spec, such as spec.target.nodeNames.
var nodesPathFormat = regexp.MustCompile(`^spec(\.[A-Za-z0-9_]+)+$`)

// The kinds of the templates that the core runs itself. Each other kind is the custom resource of a test runner.
var (
	// jobGVK is the kind of a Job template.
	jobGVK = batchv1.SchemeGroupVersion.WithKind("Job")
	// podGVK is the kind of a Pod template.
	podGVK = corev1.SchemeGroupVersion.WithKind("Pod")
)

// The values of the enums of a ValidationTest.
var (
	// batchFailurePolicies are the values of batchFailurePolicy.
	batchFailurePolicies = []incidentv1alpha1.BatchFailurePolicy{
		incidentv1alpha1.BatchFailurePolicyFail,
		incidentv1alpha1.BatchFailurePolicyIgnore,
	}
	// conditionStatuses are the values of the status of a condition of a test runner.
	conditionStatuses = []metav1.ConditionStatus{metav1.ConditionTrue, metav1.ConditionFalse, metav1.ConditionUnknown}
)

// applyDefaults sets the defaults of a test: one node in a batch, the policy Fail, and a timeout of 30 minutes.
// NVSentinel: lifecycle-manager/pkg/config/config.go: applyDefaults
func applyDefaults(spec *incidentv1alpha1.ValidationTestSpec) {
	if spec.MinimumNodesPerBatch == 0 {
		spec.MinimumNodesPerBatch = defaultMinimumNodesPerBatch
	}

	if spec.BatchFailurePolicy == "" {
		spec.BatchFailurePolicy = incidentv1alpha1.BatchFailurePolicyFail
	}

	if spec.Timeout == nil {
		spec.Timeout = &metav1.Duration{Duration: defaultTimeout}
	}
}

// validate returns each rule of a ValidationTest that test breaks.
// NVSentinel: lifecycle-manager/pkg/config/config.go: validateTest
// NVSentinel: lifecycle-manager/pkg/config/config.go: validateProvider
func validate(ctx context.Context, test *incidentv1alpha1.ValidationTest) error {
	allErrs := validateName(test.Name, field.NewPath("metadata", "name"))

	spec, path := &test.Spec, field.NewPath("spec")

	if spec.Template == nil && spec.Plugin == "" {
		allErrs = append(allErrs, field.Required(path, "set template, plugin, or both"))
	}

	allErrs = append(allErrs, maxCharacters(spec.Plugin, maxPluginLength, path.Child("plugin"))...)
	allErrs = append(allErrs, validateTemplate(ctx, spec, path)...)
	allErrs = append(allErrs, maxCharacters(spec.PassIf, maxPassIfLength, path.Child("passIf"))...)

	switch {
	case spec.MinimumNodesPerBatch < 1:
		allErrs = append(allErrs, field.Invalid(
			path.Child("minimumNodesPerBatch"),
			spec.MinimumNodesPerBatch,
			"must be at least 1",
		))
	case !spec.SupportsBatchingNodes && spec.MinimumNodesPerBatch != 1:
		allErrs = append(allErrs, field.Invalid(
			path.Child("minimumNodesPerBatch"),
			spec.MinimumNodesPerBatch,
			"must be 1 when supportsBatchingNodes is false",
		))
	}

	if !slices.Contains(batchFailurePolicies, spec.BatchFailurePolicy) {
		allErrs = append(allErrs, field.NotSupported(
			path.Child("batchFailurePolicy"),
			spec.BatchFailurePolicy,
			batchFailurePolicies,
		))
	}

	if spec.Timeout.Duration < minTimeout {
		allErrs = append(allErrs, field.Invalid(
			path.Child("timeout"),
			spec.Timeout.Duration.String(),
			fmt.Sprintf("must be at least %s", minTimeout),
		))
	}

	if spec.Retries < 0 || spec.Retries > maxRetries {
		allErrs = append(allErrs, field.Invalid(
			path.Child("retries"),
			spec.Retries,
			fmt.Sprintf("must be from 0 to %d", maxRetries),
		))
	}

	allErrs = append(allErrs, validatePatterns(spec.EnvPatterns, path.Child("envPatterns"))...)
	allErrs = append(allErrs, validatePatterns(spec.VolumeMountPatterns, path.Child("volumeMountPatterns"))...)

	return allErrs.ToAggregate()
}

// validatePatterns checks that each pattern of a glob list at path is a glob of filepath.Match, and not empty.
func validatePatterns(patterns []string, path *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	for _, pattern := range patterns {
		if _, err := filepath.Match(pattern, ""); pattern == "" || err != nil {
			allErrs = append(allErrs, field.Invalid(path, pattern, "must be a glob pattern of a name"))
		}
	}

	return allErrs
}

// validateName checks the name of a test: a rule or a request names the test with it, so it is a DNS subdomain.
func validateName(name string, path *field.Path) field.ErrorList {
	if name == "" {
		return field.ErrorList{field.Required(path, "a rule or a request names the test with it")}
	}

	var allErrs field.ErrorList

	for _, msg := range validation.IsDNS1123Subdomain(name) {
		allErrs = append(allErrs, field.Invalid(path, name, msg))
	}

	return allErrs
}

// validateTemplate checks the template as the API server checks an embedded resource, and decodes a Job or a Pod.
func validateTemplate(
	ctx context.Context,
	spec *incidentv1alpha1.ValidationTestSpec,
	path *field.Path,
) field.ErrorList {
	if spec.Template == nil {
		if hasRunnerField(spec) {
			return field.ErrorList{field.Forbidden(path, "nodesPath, successCondition and failureCondition need a template")}
		}

		return nil
	}

	gvk, allErrs := templateKind(ctx, spec.Template.Raw, path.Child("template"))
	if len(allErrs) > 0 {
		return allErrs
	}

	switch gvk {
	case jobGVK:
		return validateJob(spec, path)
	case podGVK:
		return validatePod(spec, path)
	}

	return validateRunner(spec, path)
}

// hasRunnerField reports whether spec has a field of a test runner: nodesPath, successCondition or failureCondition.
func hasRunnerField(spec *incidentv1alpha1.ValidationTestSpec) bool {
	return spec.NodesPath != "" || spec.SuccessCondition != nil || spec.FailureCondition != nil
}

// validateJob checks a test with the template of a Job: the conditions of the outcome, no nodesPath, and a decode.
func validateJob(spec *incidentv1alpha1.ValidationTestSpec, path *field.Path) field.ErrorList {
	allErrs := validateOutcome(spec, path)

	if spec.NodesPath != "" {
		forbidden := field.Forbidden(path.Child("nodesPath"), "a Job runs on the node of its pod, with no nodesPath")
		allErrs = append(allErrs, forbidden)
	}

	return append(allErrs, decodeTemplate(spec, jobGVK, path)...)
}

// validatePod checks a test with the template of a Pod, which only a Preflight rule runs: no field of an outcome.
func validatePod(spec *incidentv1alpha1.ValidationTestSpec, path *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if hasRunnerField(spec) || spec.PassIf != "" {
		forbidden := field.Forbidden(
			path,
			"a Pod runs only as a preflight check, with no nodesPath, successCondition, failureCondition or passIf",
		)
		allErrs = append(allErrs, forbidden)
	}

	return append(allErrs, decodeTemplate(spec, podGVK, path)...)
}

// decodeTemplate decodes the template of a Job or a Pod strictly, and returns the error of a field that it lacks.
func decodeTemplate(
	spec *incidentv1alpha1.ValidationTestSpec,
	gvk schema.GroupVersionKind,
	path *field.Path,
) field.ErrorList {
	if _, _, err := codecs.UniversalDeserializer().Decode(spec.Template.Raw, nil, nil); err != nil {
		return field.ErrorList{field.Invalid(path.Child("template"), gvk.Kind, err.Error())}
	}

	return nil
}

// validateOutcome checks the conditions of the outcome of a Job or a runner: both are set, with a type and a status.
func validateOutcome(spec *incidentv1alpha1.ValidationTestSpec, path *field.Path) field.ErrorList {
	if spec.SuccessCondition == nil || spec.FailureCondition == nil {
		return field.ErrorList{
			field.Required(path, "the template of a Job or a test runner needs successCondition and failureCondition"),
		}
	}

	allErrs := validateCondition(spec.SuccessCondition, path.Child("successCondition"))

	return append(allErrs, validateCondition(spec.FailureCondition, path.Child("failureCondition"))...)
}

// PreflightOnly reports whether the template of test is a Pod, which only the preflight webhook runs.
func PreflightOnly(test *incidentv1alpha1.ValidationTest) bool {
	if test.Spec.Template == nil {
		return false
	}

	typeMeta := metav1.TypeMeta{}
	if err := json.Unmarshal(test.Spec.Template.Raw, &typeMeta); err != nil {
		return false
	}

	return typeMeta.GroupVersionKind() == podGVK
}

// templateKind returns the kind of the template raw, and the errors that the API server finds in an embedded resource.
func templateKind(ctx context.Context, raw []byte, path *field.Path) (schema.GroupVersionKind, field.ErrorList) {
	template := &unstructured.Unstructured{}
	if err := json.Unmarshal(raw, &template.Object); err != nil {
		return schema.GroupVersionKind{}, field.ErrorList{field.Invalid(path, string(raw), "must be an object")}
	}

	return template.GroupVersionKind(), objectmeta.Validate(ctx, path, template.Object, nil, true)
}

// validateRunner checks a test with the template of a test runner, and that the core can set the nodes at nodesPath.
func validateRunner(spec *incidentv1alpha1.ValidationTestSpec, path *field.Path) field.ErrorList {
	allErrs := validateOutcome(spec, path)

	nodesPath := path.Child("nodesPath")
	if spec.NodesPath == "" {
		return append(allErrs, field.Required(nodesPath, "the template of a test runner needs the field of the nodes"))
	}

	allErrs = append(allErrs, maxCharacters(spec.NodesPath, maxNodesPathLength, nodesPath)...)

	if !nodesPathFormat.MatchString(spec.NodesPath) {
		allErrs = append(allErrs, field.Invalid(
			nodesPath,
			spec.NodesPath,
			"must be a field under spec, such as spec.target.nodeNames",
		))
	}

	runner := &unstructured.Unstructured{}
	if err := runner.UnmarshalJSON(spec.Template.Raw); err != nil {
		return append(allErrs, field.Invalid(path.Child("template"), runner.GetKind(), err.Error()))
	}

	err := unstructured.SetNestedStringSlice(runner.Object, nil, strings.Split(spec.NodesPath, ".")...)
	if err != nil {
		allErrs = append(allErrs, field.Invalid(nodesPath, spec.NodesPath, err.Error()))
	}

	return allErrs
}

// validateCondition checks a condition of a test runner: its type, and a status of True, False or Unknown.
// NVSentinel: lifecycle-manager/pkg/config/config.go: validateConditionSpec
func validateCondition(condition *incidentv1alpha1.ConditionMatch, path *field.Path) field.ErrorList {
	var allErrs field.ErrorList

	if condition.Type == "" {
		allErrs = append(allErrs, field.Required(path.Child("type"), ""))
	}

	allErrs = append(allErrs, maxCharacters(condition.Type, maxConditionTypeLength, path.Child("type"))...)

	if !slices.Contains(conditionStatuses, condition.Status) {
		allErrs = append(allErrs, field.NotSupported(path.Child("status"), condition.Status, conditionStatuses))
	}

	return allErrs
}

// maxCharacters checks that the string at path has at most limit characters.
func maxCharacters(value string, limit int, path *field.Path) field.ErrorList {
	if utf8.RuneCountInString(value) > limit {
		return field.ErrorList{field.TooLongCharacters(path, value, limit)}
	}

	return nil
}
