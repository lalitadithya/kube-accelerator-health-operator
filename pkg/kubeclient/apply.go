package kubeclient

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// ApplyStatus applies status to obj with server-side apply as fieldOwner, and returns the object of the reply.
func ApplyStatus(ctx context.Context, c client.Client, obj client.Object, status any, fieldOwner string,
	lock bool) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(status)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the status of %s: %w", obj.GetName(), err)
	}

	metadata, err := applyMetadata(obj, lock)
	if err != nil {
		return nil, err
	}

	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata, "status": content}}
	apply.SetGroupVersionKind(gvk)

	err = c.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(fieldOwner),
		client.ForceOwnership)
	if err != nil {
		return nil, err
	}

	return apply, nil
}

// ApplySpec applies spec to obj as fieldOwner, with force and the trace annotation of obj, and returns the reply.
func ApplySpec(ctx context.Context, c client.Client, obj client.Object, spec any, fieldOwner string,
	lock bool) (*unstructured.Unstructured, error) {
	content, err := runtime.DefaultUnstructuredConverter.ToUnstructured(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to convert the spec of %s: %w", obj.GetName(), err)
	}

	metadata, err := applyMetadata(obj, lock)
	if err != nil {
		return nil, err
	}

	if traceparent, ok := obj.GetAnnotations()[tracing.Annotation]; ok {
		metadata["annotations"] = map[string]any{tracing.Annotation: traceparent}
	}

	gvk, err := apiutil.GVKForObject(obj, c.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of %s: %w", obj.GetName(), err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata, "spec": content}}
	apply.SetGroupVersionKind(gvk)

	err = c.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(fieldOwner),
		client.ForceOwnership)
	if err != nil {
		return nil, err
	}

	return apply, nil
}

// applyMetadata returns the metadata of an apply to obj: name, namespace, UID, and with lock the resourceVersion.
func applyMetadata(obj client.Object, lock bool) (map[string]any, error) {
	if obj.GetUID() == "" {
		return nil, fmt.Errorf("the object %s has no UID: an apply needs the object that a read returned", obj.GetName())
	}

	metadata := map[string]any{"name": obj.GetName(), "uid": string(obj.GetUID())}
	if obj.GetNamespace() != "" {
		metadata["namespace"] = obj.GetNamespace()
	}

	if lock {
		metadata["resourceVersion"] = obj.GetResourceVersion()
	}

	return metadata, nil
}
