package controller

// This file writes the finalizer of the stage to the Incidents.

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// applyFinalizer adds the finalizer of the stage to the Incident, or removes it, with a server-side apply of the field
// manager of the stage. Thus a deleted Incident stays until its quarantine ends. The finalizers are a set: the apply
// changes only the finalizer of the stage, so it does not conflict with another write. The apply has the UID of the
// Incident, so it never creates an Incident. A removal from an Incident that is gone succeeds. A finalizer of the stage
// that another field manager owns needs a merge patch (see removeFinalizerOfAnotherManager).
func (r *Reconciler) applyFinalizer(ctx context.Context, incident *v1alpha1.Incident, present bool) error {
	apply, err := r.finalizerApply(incident, present)
	if err != nil {
		return err
	}

	err = r.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(apply), client.FieldOwner(Name))
	if err != nil && !present && apierrors.IsConflict(err) {
		// The API server refuses an apply with the UID of an Incident that is gone with a conflict.
		if gone, getErr := r.gone(ctx, incident); gone && getErr == nil {
			return nil
		}
	}

	if err != nil {
		return err
	}

	if !present && slices.Contains(apply.GetFinalizers(), v1alpha1.QuarantineFinalizer) {
		return r.removeFinalizerOfAnotherManager(ctx, apply)
	}

	// The client writes the reply of the API server into apply.
	return r.writes.Remember(apply)
}

// finalizerApply returns the apply of the finalizer of the stage to the Incident: its name, its UID, and the finalizer
// when present is set. The scheme of the client gives the group of the Incidents: the group of the CRD, or of the
// apiserver.
func (r *Reconciler) finalizerApply(incident *v1alpha1.Incident, present bool) (*unstructured.Unstructured, error) {
	metadata := map[string]any{"name": incident.Name, "uid": string(incident.UID)}
	if present {
		metadata["finalizers"] = []any{v1alpha1.QuarantineFinalizer}
	}

	gvk, err := apiutil.GVKForObject(incident, r.client.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to find the kind of Incident %s: %w", incident.Name, err)
	}

	apply := &unstructured.Unstructured{Object: map[string]any{"metadata": metadata}}
	apply.SetGroupVersionKind(gvk)

	return apply, nil
}

// removeFinalizerOfAnotherManager removes the finalizer of the stage from applied, the Incident that the apply
// returned, with a merge patch. It is an exception to the server-side apply. Another field manager owns the finalizer,
// such as the merge patch of an earlier version of the stage. An apply removes only the fields of its own field
// manager. The patch has the resourceVersion of applied, so it fails with a conflict after another write.
func (r *Reconciler) removeFinalizerOfAnotherManager(ctx context.Context, applied *unstructured.Unstructured) error {
	finalizers := slices.DeleteFunc(slices.Clone(applied.GetFinalizers()), func(finalizer string) bool {
		return finalizer == v1alpha1.QuarantineFinalizer
	})

	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"finalizers": finalizers, "resourceVersion": applied.GetResourceVersion(),
	}})
	if err != nil {
		return fmt.Errorf("failed to build the finalizer patch of Incident %s: %w", applied.GetName(), err)
	}

	patched := &unstructured.Unstructured{}
	patched.SetGroupVersionKind(applied.GroupVersionKind())
	patched.SetName(applied.GetName())

	err = r.client.Patch(ctx, patched, client.RawPatch(types.MergePatchType, patch), client.FieldOwner(Name))
	if err != nil {
		return err
	}

	return r.writes.Remember(patched)
}

// gone reports whether the Incident is gone, or the API server has another Incident with its name.
func (r *Reconciler) gone(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	current := &v1alpha1.Incident{}

	err := r.client.Get(ctx, client.ObjectKeyFromObject(incident), current)
	if apierrors.IsNotFound(err) {
		return true, nil
	}

	if err != nil {
		return false, err
	}

	return current.UID != incident.UID, nil
}
