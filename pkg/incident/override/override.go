package override

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/klog/v2"

	internalvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// namePattern is the format of the name of a rule.
var namePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// The values that a rule can set.
var (
	// statuses are the statuses that a rule can set.
	statuses = []incidentv1alpha1.ReportStatus{
		incidentv1alpha1.ReportStatusCritical,
		incidentv1alpha1.ReportStatusWarning,
		incidentv1alpha1.ReportStatusInfo,
		incidentv1alpha1.ReportStatusResolved,
	}
	// scopes are the scopes of a step that a rule can set: the incident gRPC API refuses a node group.
	scopes = []incidentv1alpha1.ScopeType{incidentv1alpha1.ScopeDevice, incidentv1alpha1.ScopeNode}
)

// codecs decode an OverrideConfiguration, and refuse a field that the API does not have.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(incidentv1alpha1.AddConfigurationToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// Overrides are the override rules of the incident service, in the order of the file.
// NVSentinel: platform-connectors/pkg/transformers/overrides/transformer.go: Processor
type Overrides struct {
	// rules are the compiled rules.
	rules []rule
}

// Load reads and compiles the rules of the OverrideConfiguration in the YAML file at path, or returns nil for no path.
// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: LoadConfig
// NVSentinel: platform-connectors/pkg/transformers/overrides/transformer.go: NewProcessor
func Load(path string) (*Overrides, error) {
	if path == "" {
		return nil, nil
	}

	registerMetrics()

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the override configuration: %w", err)
	}

	obj, _, err := codecs.UniversalDeserializer().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the override configuration %s: %w", path, err)
	}

	config, ok := obj.(*incidentv1alpha1.OverrideConfiguration)
	if !ok {
		return nil, fmt.Errorf("the override configuration %s is a %T, not an OverrideConfiguration", path, obj)
	}

	overrides, err := compile(config.Spec.Rules)
	if err != nil {
		return nil, fmt.Errorf("failed to validate the override configuration %s: %w", path, err)
	}

	klog.InfoS("Loaded the override rules of the incident service", "file", path, "rules", len(overrides.rules))

	return overrides, nil
}

// compile checks the rules against the limits of the API, and compiles them.
// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Config.Validate
// NVSentinel: platform-connectors/pkg/transformers/overrides/cel.go: compileRules
func compile(specs []incidentv1alpha1.OverrideRule) (*Overrides, error) {
	var errs []error

	switch {
	case len(specs) == 0:
		errs = append(errs, fmt.Errorf("spec.rules has no rule: %w", sharederrors.ErrInvalid))
	case len(specs) > maxRules:
		errs = append(errs, fmt.Errorf("spec.rules has %d rules, and the limit is %d", len(specs), maxRules))
	}

	overrides := &Overrides{}

	for _, spec := range specs {
		compiled, err := compileRule(spec, overrides.rules)
		if err != nil {
			errs = append(errs, err)

			continue
		}

		overrides.rules = append(overrides.rules, compiled)
		overridesApplied.WithLabelValues(compiled.name, fieldStatus)
		overridesApplied.WithLabelValues(compiled.name, fieldRecoveryLadder)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	return overrides, nil
}

// compileRule checks one rule against the limits of the API and the rules before it, and compiles it.
// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Rule.Validate
func compileRule(spec incidentv1alpha1.OverrideRule, before []rule) (rule, error) {
	validName := namePattern.MatchString(spec.Name) && len(spec.Name) <= maxNameLength
	validWhen := spec.When != "" && len(spec.When) <= maxWhenLength

	switch {
	case !validName:
		return rule{}, fmt.Errorf(
			"the rule %q with the expression %q needs a name of at most %d lowercase letters, digits and dashes",
			spec.Name,
			spec.When,
			maxNameLength,
		)
	case hasRule(before, spec.Name):
		return rule{}, fmt.Errorf("two rules have the name %s", spec.Name)
	case !validWhen:
		return rule{}, fmt.Errorf("the rule %s needs a when expression of 1 to %d characters", spec.Name, maxWhenLength)
	}

	if err := checkOverride(spec.Override); err != nil {
		return rule{}, fmt.Errorf("failed to check the override of the rule %s: %w", spec.Name, err)
	}

	when, err := celrule.NewReportRule(spec.When)
	if err != nil {
		return rule{}, fmt.Errorf("failed to compile the rule %s: %w", spec.Name, err)
	}

	return rule{
		name:     spec.Name,
		when:     when,
		override: spec.Override,
	}, nil
}

// hasRule reports whether rules has a rule with the name.
func hasRule(rules []rule, name string) bool {
	for _, compiled := range rules {
		if compiled.name == name {
			return true
		}
	}

	return false
}

// checkOverride returns an error for an override with no field, or with a value that a rule cannot set.
// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Override.ParseRecommendedAction
func checkOverride(override incidentv1alpha1.IncidentOverride) error {
	switch {
	case override.Status == "" && override.RecoveryLadder == nil:
		return fmt.Errorf("the override sets no field: %w", sharederrors.ErrInvalid)
	case override.Status != "" && !slices.Contains(statuses, override.Status):
		return fmt.Errorf("the status %q is not one of %v", override.Status, statuses)
	}

	return checkLadder(override.RecoveryLadder)
}

// checkLadder returns an error for a ladder of a rule with no step, too many steps, or a step that a rule cannot set.
// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Override.validateEscalationActions
func checkLadder(ladder []incidentv1alpha1.RecoveryStep) error {
	switch {
	case ladder != nil && len(ladder) == 0:
		return fmt.Errorf("the recoveryLadder has no step: %w", sharederrors.ErrInvalid)
	case len(ladder) > internalvalidation.MaxSteps:
		return fmt.Errorf("the recoveryLadder has %d steps, and the limit is %d", len(ladder), internalvalidation.MaxSteps)
	}

	for _, step := range ladder {
		if !slices.Contains(scopes, step.Scope) {
			return fmt.Errorf(
				"the step %q of the recoveryLadder has the scope %q, not one of %v",
				step.Action,
				step.Scope,
				scopes,
			)
		}

		allErrs := internalvalidation.ValidateRecoveryAction(step.Action, field.NewPath("recoveryLadder", "action"))
		if len(allErrs) > 0 {
			return fmt.Errorf("the step %q of the recoveryLadder: %w", step.Action, allErrs.ToAggregate())
		}
	}

	return nil
}

// Apply returns the incidents of a call after the first rule that matches each, and the rule of each changed copy.
// NVSentinel: platform-connectors/pkg/transformers/overrides/transformer.go: Processor.Transform
func (o *Overrides) Apply(
	ctx context.Context,
	nodeName string,
	agent string,
	incidents []*incidentv1.Incident,
) ([]*incidentv1.Incident, map[*incidentv1.Incident]string, error) {
	overridden := make([]*incidentv1.Incident, 0, len(incidents))
	rules := map[*incidentv1.Incident]string{}

	for _, incident := range incidents {
		result, rule, err := o.applyFirst(ctx, nodeName, agent, incident)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to override the incident %q: %w", incident.GetReason(), err)
		}

		if rule != "" {
			rules[result] = rule
		}

		overridden = append(overridden, result)
	}

	return overridden, rules, nil
}

// applyFirst returns the incident after the first rule that matches it, and the name of the rule when it changed it.
func (o *Overrides) applyFirst(
	ctx context.Context,
	nodeName string,
	agent string,
	incident *incidentv1.Incident,
) (*incidentv1.Incident, string, error) {
	report, err := convert.IncidentReportSpec(nodeName, agent, incident)
	if err != nil {
		return nil, "", fmt.Errorf("failed to convert the incident to its report: %w", err)
	}

	view, err := celrule.ReportView(&report)
	if err != nil {
		return nil, "", fmt.Errorf("failed to read the report of the incident: %w", err)
	}

	for _, rule := range o.rules {
		matched, err := rule.when.Evaluate(ctx, view)
		if err != nil {
			evaluationErrors.Inc()

			return nil, "", fmt.Errorf("failed to evaluate the override rule %s: %w", rule.name, err)
		}

		if !matched {
			continue
		}

		if overridden, changed := rule.apply(ctx, incident, &report); changed {
			return overridden, rule.name, nil
		}

		return incident, "", nil
	}

	return incident, "", nil
}

// remediationLadder returns the recovery ladder of a rule as the steps of the incident gRPC API, in order.
func remediationLadder(ladder []incidentv1alpha1.RecoveryStep) []*incidentv1.RemediationStep {
	steps := make([]*incidentv1.RemediationStep, 0, len(ladder))

	for _, step := range ladder {
		steps = append(steps, &incidentv1.RemediationStep{
			Scope:           incidentv1.ScopeType(incidentv1.ScopeType_value[string(step.Scope)]),
			SuggestedAction: step.Action,
		})
	}

	return steps
}
