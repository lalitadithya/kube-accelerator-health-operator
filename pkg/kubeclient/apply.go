package kubeclient

// This file writes the status of the objects of the pipeline with server-side apply. Each controller applies only the
// fields that it owns, with its own field manager. Thus its writes do not conflict with the writes of another writer.

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// ApplyStatus applies status, the fields of the status of obj that the field manager fieldOwner owns, with server-side
// apply. The apply removes a field that fieldOwner applied before and that status leaves out. It forces the ownership
// of the fields, so it takes over a field that another writer set.
//
// The apply has the UID of obj, so it fails on another object with the name. With lock, it also has the
// resourceVersion of obj: it then fails with a conflict when obj changed after the read, as an update does.
//
// It returns the object that the API server returned after the apply.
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

	// The client writes the reply of the API server into apply.
	err = c.Status().Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(fieldOwner),
		client.ForceOwnership)
	if err != nil {
		return nil, err
	}

	return apply, nil
}

// applyMetadata returns the metadata of an apply to obj: its name, its namespace and its UID, and its resourceVersion
// with lock. An apply with a UID never creates an object: the API server refuses it with a conflict.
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
