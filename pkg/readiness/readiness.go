package readiness

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"

	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// namePattern is the format of the name of a criterion.
var namePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// codecs decode a ReadinessConfiguration, and refuse a field that the API does not have.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	utilruntime.Must(incidentv1alpha1.AddConfigurationToScheme(scheme))

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// Criteria are the readiness criteria of the new nodes, in the order of the file.
type Criteria struct {
	// Items are the criteria.
	Items []Criterion
	// ResourceSlices is what the criteria read of the ResourceSlices of a node.
	ResourceSlices celrule.ResourceSliceWatch
}

// Load reads and compiles the criteria of the ReadinessConfiguration in the YAML file at path, or none for no path.
// NVSentinel: lifecycle-manager/pkg/config/config.go: LoadConfig
// NVSentinel: lifecycle-manager/pkg/config/config.go: loadRaw
func Load(path string) (*Criteria, error) {
	if path == "" {
		return &Criteria{}, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the readiness configuration: %w", err)
	}

	obj, _, err := codecs.UniversalDeserializer().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the readiness configuration %s: %w", path, err)
	}

	config, ok := obj.(*incidentv1alpha1.ReadinessConfiguration)
	if !ok {
		return nil, fmt.Errorf("the readiness configuration %s is a %T, not a ReadinessConfiguration", path, obj)
	}

	criteria, err := compile(config.Spec.Criteria)
	if err != nil {
		return nil, fmt.Errorf("failed to validate the readiness configuration %s: %w", path, err)
	}

	return criteria, nil
}

// compile checks the criteria against the limits of the API, compiles them, and finds what they read.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: buildReadinessPrograms
func compile(specs []incidentv1alpha1.ReadinessCriterion) (*Criteria, error) {
	var errs []error

	if len(specs) > maxCriteria {
		errs = append(errs, fmt.Errorf("spec.criteria has %d criteria, and the limit is %d", len(specs), maxCriteria))
	}

	criteria := &Criteria{}
	expressions := make([]string, 0, len(specs))

	for _, spec := range specs {
		criterion, err := compileCriterion(spec, criteria.Items)
		if err != nil {
			errs = append(errs, err)

			continue
		}

		criteria.Items = append(criteria.Items, criterion)
		expressions = append(expressions, spec.Expression)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	watch, err := celrule.WatchResourceSlices(expressions)
	if err != nil {
		return nil, fmt.Errorf("failed to find the ResourceSlices that the criteria read: %w", err)
	}

	criteria.ResourceSlices = watch

	return criteria, nil
}

// compileCriterion checks one criterion against the limits of the API and the criteria before it, and compiles it.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: buildReadinessProgram
func compileCriterion(spec incidentv1alpha1.ReadinessCriterion, before []Criterion) (Criterion, error) {
	if err := checkLimits(spec, before); err != nil {
		return Criterion{}, fmt.Errorf("failed to check the limits of the criterion: %w", err)
	}

	err := celrule.CheckBooleanExpression(celrule.NodeVar, spec.Expression, celrule.CriteriaOptions()...)
	if err != nil {
		return Criterion{}, fmt.Errorf("failed to compile the criterion %s: %w", spec.Name, err)
	}

	rule, err := celrule.NewNodeRule(spec.Expression, celrule.CriteriaOptions()...)
	if err != nil {
		return Criterion{}, fmt.Errorf("failed to compile the criterion %s: %w", spec.Name, err)
	}

	uncached, err := celrule.UncachedField(spec.Expression)
	if err != nil {
		return Criterion{}, fmt.Errorf("failed to find the fields that the criterion %s reads: %w", spec.Name, err)
	}

	return Criterion{
		Name:       spec.Name,
		Expression: spec.Expression,
		Uncached:   uncached,
		rule:       rule,
	}, nil
}

// checkLimits returns an error for a name or an expression out of the limits of the API, and for a name of before.
// NVSentinel: lifecycle-manager/pkg/config/config.go: validateCriteriaList
func checkLimits(spec incidentv1alpha1.ReadinessCriterion, before []Criterion) error {
	isValidName := namePattern.MatchString(spec.Name) && len(spec.Name) <= maxNameLength
	if !isValidName {
		return fmt.Errorf(
			"the criterion %q with the expression %q needs a name of at most %d lowercase letters, digits and dashes",
			spec.Name,
			spec.Expression,
			maxNameLength,
		)
	}

	for _, criterion := range before {
		if criterion.Name == spec.Name {
			return fmt.Errorf("two criteria have the name %s", spec.Name)
		}
	}

	isValidExpression := spec.Expression != "" && len(spec.Expression) <= maxExpressionLength
	if !isValidExpression {
		return fmt.Errorf("the criterion %s needs an expression of 1 to %d characters", spec.Name, maxExpressionLength)
	}

	return nil
}

// Uncached returns the first criterion that reads a Node field outside the cache, or nil.
func (c *Criteria) Uncached() *Criterion {
	for i := range c.Items {
		if c.Items[i].Uncached != "" {
			return &c.Items[i]
		}
	}

	return nil
}

// Evaluate returns the first criterion that the node and its ResourceSlices of reader miss, or "".
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteria
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evaluateCriteriaWithSlices
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: evalCriterion
func (c *Criteria) Evaluate(ctx context.Context, reader client.Reader, node *corev1.Node) (string, error) {
	if len(c.Items) == 0 {
		return "", nil
	}

	var resourceSlices []resourcev1.ResourceSlice

	if c.ResourceSlices.Enabled {
		var err error

		resourceSlices, err = ResourceSlicesOf(ctx, reader, node.Name)
		if err != nil {
			return "", fmt.Errorf("failed to read the ResourceSlices: %w", err)
		}
	}

	activation, err := celrule.NodeActivation(node, resourceSlices)
	if err != nil {
		return "", fmt.Errorf("failed to convert the node %s for the criteria: %w", node.Name, err)
	}

	for _, criterion := range c.Items {
		met, err := criterion.rule.EvaluateActivation(ctx, activation)
		if err != nil {
			return criterion.Name, fmt.Errorf("failed to evaluate the criterion %s: %w", criterion.Name, err)
		}

		if !met {
			return criterion.Name, nil
		}
	}

	return "", nil
}

// ResourceSlicesOf returns the ResourceSlices of the node, from the index of the cache of reader.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness.go: listResourceSlicesForNode
func ResourceSlicesOf(ctx context.Context, reader client.Reader, nodeName string) ([]resourcev1.ResourceSlice, error) {
	var resourceSlices resourcev1.ResourceSliceList

	err := reader.List(ctx, &resourceSlices, client.MatchingFields{sharedtypes.ResourceSliceNodeIndex: nodeName})
	if err != nil {
		return nil, fmt.Errorf("failed to list the ResourceSlices of node %s: %w", nodeName, err)
	}

	return resourceSlices.Items, nil
}
