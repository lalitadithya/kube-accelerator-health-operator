package kubeclient

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// ApplyStatus applies status to obj with server-side apply as fieldOwner, and returns the object of the reply.
func ApplyStatus(
	ctx context.Context,
	kubeClient client.Client,
	obj client.Object,
	status any,
	fieldOwner string,
	lock bool,
) (*unstructured.Unstructured, error) {
	gvk, err := apiutil.GVKForObject(obj, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	apply, err := applyObject(gvk, obj, "status", status, lock)
	if err != nil {
		return nil, fmt.Errorf("failed to build the status apply of %s: %w", obj.GetName(), err)
	}

	err = kubeClient.Status().Apply(
		ctx,
		client.ApplyConfigurationFromUnstructured(apply),
		client.FieldOwner(fieldOwner),
		client.ForceOwnership,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the status of %s: %w", obj.GetName(), err)
	}

	return apply, nil
}

// ApplySpec applies spec to obj as fieldOwner, with force and the trace annotation of obj, and returns the reply.
func ApplySpec(
	ctx context.Context,
	kubeClient client.Client,
	obj client.Object,
	spec any,
	fieldOwner string,
	lock bool,
) (*unstructured.Unstructured, error) {
	gvk, err := apiutil.GVKForObject(obj, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	apply, err := SpecApply(gvk, obj, spec, lock)
	if err != nil {
		return nil, err
	}

	err = kubeClient.Apply(
		ctx,
		client.ApplyConfigurationFromUnstructured(apply),
		client.FieldOwner(fieldOwner),
		client.ForceOwnership,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the spec of %s: %w", obj.GetName(), err)
	}

	return apply, nil
}

// SpecApply returns the apply of spec as the spec of obj of the kind gvk, with the trace annotation of obj.
func SpecApply(
	gvk schema.GroupVersionKind,
	obj client.Object,
	spec any,
	lock bool,
) (*unstructured.Unstructured, error) {
	apply, err := applyObject(gvk, obj, "spec", spec, lock)
	if err != nil {
		return nil, fmt.Errorf("failed to build the spec apply of %s: %w", obj.GetName(), err)
	}

	if traceparent, ok := obj.GetAnnotations()[incidentv1alpha1.TraceparentAnnotation]; ok {
		apply.SetAnnotations(map[string]string{incidentv1alpha1.TraceparentAnnotation: traceparent})
	}

	return apply, nil
}

// applyObject returns the apply of value as the field of obj: name, namespace, UID, and with lock the resourceVersion.
func applyObject(
	gvk schema.GroupVersionKind,
	obj client.Object,
	field string,
	value any,
	lock bool,
) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(value)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the %s: %w", field, err)
	}

	metadata := map[string]any{"name": obj.GetName(), "uid": string(obj.GetUID())}
	if obj.GetNamespace() != "" {
		metadata["namespace"] = obj.GetNamespace()
	}

	if lock {
		metadata["resourceVersion"] = obj.GetResourceVersion()
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata, field: content}}
	apply.SetGroupVersionKind(gvk)

	return apply, nil
}
