package gang

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/cel-go/cel"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
)

// PodGroupGroupKind is the native PodGroup of Kubernetes. The cluster gives its version.
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: PodGroupGroupKind
var PodGroupGroupKind = schema.GroupKind{
	Group: "scheduling.k8s.io",
	Kind:  "PodGroup",
}

// Discoverer finds the PodGroup of a pod with the gang discovery of a Preflight rule, and reads the size of its gang.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: KubernetesDiscoverer
type Discoverer struct {
	// config is the gang discovery of the rule.
	config *incidentv1alpha1.GangDiscovery
	// minCountProgram is the compiled minCountExpr of a PodGroup scheduler, or nil for native Kubernetes.
	minCountProgram cel.Program
}

// NewDiscoverers returns a Discoverer for each Preflight rule with a gang discovery, by rule, or the compile errors.
// NVSentinel: preflight/pkg/gang/factory.go: NewDiscovererFromConfig
func NewDiscoverers(policies *lifecyclepolicy.Policies) (map[string]*Discoverer, error) {
	discoverers := map[string]*Discoverer{}

	var errs []error

	for _, rule := range lifecyclepolicy.Rules(policies, incidentv1alpha1.LifecycleTriggerPreflight) {
		if rule.GangDiscovery == nil {
			continue
		}

		discoverer, err := newDiscoverer(rule.GangDiscovery)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to load the gang discovery of the Preflight rule %s: %w", rule.Name, err))

			continue
		}

		discoverers[rule.Name] = discoverer
	}

	return discoverers, errors.Join(errs...)
}

// newDiscoverer returns the Discoverer of config, with the minCountExpr of a PodGroup scheduler and the CEL limits.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: NewPodGroupDiscoverer
func newDiscoverer(config *incidentv1alpha1.GangDiscovery) (*Discoverer, error) {
	switch config.Type {
	case incidentv1alpha1.GangDiscoveryKubernetes:
		return &Discoverer{config: config}, nil
	case incidentv1alpha1.GangDiscoveryPodGroup:
	default:
		return nil, fmt.Errorf(
			"the type %q is not %s or %s",
			config.Type,
			incidentv1alpha1.GangDiscoveryKubernetes,
			incidentv1alpha1.GangDiscoveryPodGroup,
		)
	}

	env, err := cel.NewEnv(
		cel.Variable("podGroup", cel.MapType(cel.StringType, cel.DynType)),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	ast, issues := env.Compile(config.MinCountExpr)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("failed to compile minCountExpr %q: %w", config.MinCountExpr, issues.Err())
	}

	if outputType := ast.OutputType(); !returnsNumber(outputType) {
		return nil, fmt.Errorf("minCountExpr %q returns %s, not an int or a double", config.MinCountExpr, outputType)
	}

	program, err := env.Program(ast, celrule.ProgramOptions()...)
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL program: %w", err)
	}

	return &Discoverer{config: config, minCountProgram: program}, nil
}

// returnsNumber reports whether a CEL expression of outputType can return a number: an int, a double, or dyn.
func returnsNumber(outputType *cel.Type) bool {
	return outputType.IsExactType(cel.IntType) || outputType.IsExactType(cel.DoubleType) ||
		outputType.IsExactType(cel.DynType)
}

// PodGroupName returns the PodGroup that the pod names, or an error that tells where the pod must name it.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.getPodGroupName
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: getSchedulingPodGroupName
func (d *Discoverer) PodGroupName(pod *corev1.Pod) (string, error) {
	if d.config.Type == incidentv1alpha1.GangDiscoveryKubernetes {
		if pod.Spec.SchedulingGroup != nil && pod.Spec.SchedulingGroup.PodGroupName != nil {
			return *pod.Spec.SchedulingGroup.PodGroupName, nil
		}

		return "", fmt.Errorf("the pod names no PodGroup in spec.schedulingGroup.podGroupName: %w", sharederrors.ErrNotFound)
	}

	for _, key := range d.config.AnnotationKeys {
		if name := pod.Annotations[key]; name != "" {
			return name, nil
		}
	}

	for _, key := range d.config.LabelKeys {
		if name := pod.Labels[key]; name != "" {
			return name, nil
		}
	}

	return "", fmt.Errorf(
		"the pod names no PodGroup in the annotations %v or the labels %v",
		d.config.AnnotationKeys,
		d.config.LabelKeys,
	)
}

// GangID returns the ID of the gang of the PodGroup podGroup in namespace.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.ExtractGangID
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: KubernetesDiscoverer.ExtractGangID
func (d *Discoverer) GangID(namespace, podGroup string) string {
	if d.config.Type == incidentv1alpha1.GangDiscoveryKubernetes {
		return fmt.Sprintf("kubernetes-%s-%s", namespace, podGroup)
	}

	return fmt.Sprintf("%s-%s-%s", d.config.Name, namespace, podGroup)
}

// PodGroup reads the PodGroup name of namespace with reader, in the kind that mapper gives for the gang discovery.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.getPodGroup
func (d *Discoverer) PodGroup(
	ctx context.Context,
	reader client.Reader,
	mapper meta.RESTMapper,
	namespace string,
	name string,
) (*unstructured.Unstructured, error) {
	gvk, err := d.podGroupKind(mapper)
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of the PodGroups: %w", err)
	}

	podGroup := &unstructured.Unstructured{}
	podGroup.SetGroupVersionKind(gvk)

	key := client.ObjectKey{Namespace: namespace, Name: name}
	if err := reader.Get(ctx, key, podGroup); err != nil {
		return nil, fmt.Errorf("failed to get PodGroup %s/%s: %w", namespace, name, err)
	}

	return podGroup, nil
}

// podGroupKind returns the kind of the PodGroups: the served native PodGroup, or the kind of the podGroupGVR.
// NVSentinel: preflight/pkg/gang/factory.go: resolveNativePodGroupGVK
// NVSentinel: preflight/pkg/gang/factory.go: resolveGVK
func (d *Discoverer) podGroupKind(mapper meta.RESTMapper) (schema.GroupVersionKind, error) {
	if d.config.Type == incidentv1alpha1.GangDiscoveryKubernetes {
		mapping, err := mapper.RESTMapping(PodGroupGroupKind)
		if err != nil {
			return schema.GroupVersionKind{}, fmt.Errorf("failed to find the resource %q: %w", PodGroupGroupKind, err)
		}

		return mapping.GroupVersionKind, nil
	}

	gvr := schema.GroupVersionResource{
		Group:    d.config.PodGroupGVR.Group,
		Version:  d.config.PodGroupGVR.Version,
		Resource: d.config.PodGroupGVR.Resource,
	}

	gvk, err := mapper.KindFor(gvr)
	if err != nil {
		return schema.GroupVersionKind{}, fmt.Errorf("failed to find the resource %q: %w", gvr, err)
	}

	return gvk, nil
}

// MinCount returns the size of the gang of podGroup, or an error when the size is absent or not positive.
func (d *Discoverer) MinCount(ctx context.Context, podGroup *unstructured.Unstructured) (int, error) {
	count, err := d.minCount(ctx, podGroup)
	if err != nil {
		return 0, fmt.Errorf("failed to read the size of the gang: %w", err)
	}

	if count < 1 {
		return 0, fmt.Errorf(
			"the gang of the PodGroup %s/%s has the size %d, and a gang needs at least one pod",
			podGroup.GetNamespace(),
			podGroup.GetName(),
			count,
		)
	}

	return count, nil
}

// minCount returns the result of minCountExpr on podGroup, or the minCount of the gang policy of a native PodGroup.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.getPodGroupMinMember
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: KubernetesDiscoverer.getPodGroupMinCount
func (d *Discoverer) minCount(ctx context.Context, podGroup *unstructured.Unstructured) (int, error) {
	if d.minCountProgram == nil {
		minCount, found, err := nestedInt(podGroup.Object, "spec", "schedulingPolicy", "gang", "minCount")
		if err != nil {
			return 0, fmt.Errorf(
				"failed to get gang minCount from PodGroup %s/%s: %w",
				podGroup.GetNamespace(),
				podGroup.GetName(),
				err,
			)
		}

		if !found {
			return 0, fmt.Errorf(
				"the PodGroup %s/%s has no gang policy: spec.schedulingPolicy.gang.minCount is absent",
				podGroup.GetNamespace(),
				podGroup.GetName(),
			)
		}

		return minCount, nil
	}

	result, _, err := d.minCountProgram.ContextEval(ctx, map[string]any{
		"podGroup": podGroup.Object,
	})
	if err != nil {
		return 0, fmt.Errorf("failed to evaluate minCountExpr %q: %w", d.config.MinCountExpr, err)
	}

	switch number := result.Value().(type) {
	case int64:
		return int(number), nil
	case float64:
		return int(number), nil
	default:
		return 0, fmt.Errorf("minCountExpr %q returned non-numeric type %T", d.config.MinCountExpr, number)
	}
}

// OwnerReference returns the reference to podGroup that lets the garbage collector delete the gang ConfigMap with it.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: ownerReferenceForUnstructured
func OwnerReference(podGroup *unstructured.Unstructured) *metav1.OwnerReference {
	return &metav1.OwnerReference{
		APIVersion: podGroup.GetAPIVersion(),
		Kind:       podGroup.GetKind(),
		Name:       podGroup.GetName(),
		UID:        podGroup.GetUID(),
	}
}

// nestedInt returns the number at fields of obj, whether it is there, or an error for a value that is not a number.
// NVSentinel: preflight/pkg/gang/discoverer/kubernetes.go: nestedInt
func nestedInt(obj map[string]any, fields ...string) (int, bool, error) {
	value, found, err := unstructured.NestedFieldNoCopy(obj, fields...)
	if err != nil {
		return 0, found, fmt.Errorf("failed to read the field %q: %w", fields, err)
	}

	if !found {
		return 0, false, nil
	}

	switch number := value.(type) {
	case int:
		return number, true, nil
	case int32:
		return int(number), true, nil
	case int64:
		return int(number), true, nil
	case float32:
		return int(number), true, nil
	case float64:
		return int(number), true, nil
	default:
		return 0, true, fmt.Errorf("field %q is non-numeric type %T", fields, value)
	}
}
