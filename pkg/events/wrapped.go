package events

import (
	"context"
	"errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// wrapped is a reconciler that writes the Events of each reconcile on the object of the reconcile.
type wrapped struct {
	// reason is the reason of each `Warning` Event of the controller.
	reason string
	// kind is an empty object of the kind that the controller reconciles: a failed reconcile reads into a copy of it.
	kind client.Object
	// reader reads the object of a failed reconcile, such as the cache of the manager.
	reader client.Reader
	// recorder writes the Events.
	recorder recorder.EventRecorder
	// reconciler runs the reconciles.
	reconciler reconcile.Reconciler
}

// Reconcile runs a reconcile, then writes the Events of its changes, and of its error but a cancel or a conflict.
// Kubernetes: pkg/scheduler/schedule_one.go: Scheduler.handleSchedulingFailure
func (w *wrapped) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	ctx, changes := stage.WithChanges(ctx)

	result, err := w.reconciler.Reconcile(ctx, req)

	for _, change := range changes.List() {
		eventType := corev1.EventTypeNormal

		failed := change.Condition.Reason == incidentv1alpha1.ReasonFailed
		if failed {
			eventType = corev1.EventTypeWarning
		}

		w.recorder.Eventf(
			change.Object,
			nil,
			eventType,
			changeReason(change.Condition),
			eventAction,
			"%s",
			oneLine(change.Condition.Message),
		)
	}

	noWarning := err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) || apierrors.IsConflict(err)
	if noWarning {
		return result, err
	}

	object, _ := w.kind.DeepCopyObject().(client.Object)
	if w.reader.Get(ctx, req.NamespacedName, object) != nil {
		return result, err
	}

	w.recorder.Eventf(object, nil, corev1.EventTypeWarning, w.reason, eventAction, "%s", oneLine(err.Error()))

	return result, err
}
