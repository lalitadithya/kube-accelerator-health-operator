package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/events"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Reconciler reaps, resolves or escalates an Incident, and sets the gauges of its node.
type Reconciler struct {
	// client reads the Incidents from the cache, and writes them.
	client client.Client
	// ttl is the time with no activity after which the controller reaps an Incident.
	ttl time.Duration
	// clock gives the time of the TTL rule.
	clock clock.PassiveClock
}

// NewReconciler returns a Reconciler with the client, the TTL and the clock.
func NewReconciler(kubeClient client.Client, ttl time.Duration, passiveClock clock.PassiveClock) *Reconciler {
	return &Reconciler{
		client: kubeClient,
		ttl:    ttl,
		clock:  passiveClock,
	}
}

// SetupWithManager registers the controller with mgr: it watches the changes of the Incidents that plan reads.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	withEvents := events.Wrap(
		eventReason,
		&incidentv1alpha1.Incident{},
		mgr.GetCache(),
		mgr.GetEventRecorder(sharedtypes.IncidentController),
		r,
	)
	traced := stage.Traced[incidentv1alpha1.Incident](sharedtypes.IncidentController, mgr.GetCache(), withEvents)

	err := ctrl.NewControllerManagedBy(mgr).
		Named(sharedtypes.IncidentController).
		For(&incidentv1alpha1.Incident{}, builder.WithPredicates(stage.InputsChanged(incidentInputsDiffer))).
		Complete(traced)
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile plans the action on the cached Incident, applies it, and sets the gauges of the node from the Incident.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &incidentv1alpha1.Incident{}

	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		if apierrors.IsNotFound(err) {
			deleteGauges(req.Name)

			return reconcile.Result{}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to read the Incident: %w", err)
	}

	ctx = tracing.Step(ctx, tracing.StepDecide)
	next, copies := r.plan(ctx, incident)

	ctx = tracing.Step(ctx, tracing.StepExecute)

	result, err := r.apply(ctx, incident, next, copies)
	tracing.EndStep(ctx, err)

	return result, errors.Join(err, setGauges(incident))
}

// incidentInputsDiffer reports whether two versions of an Incident differ in a field that plan or the gauges read.
func incidentInputsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	conditionsChanged := !apiequality.Semantic.DeepEqual(oldIncident.Status.Conditions, newIncident.Status.Conditions)
	requestsChanged := !apiequality.Semantic.DeepEqual(
		stageRequests(&oldIncident.Status),
		stageRequests(&newIncident.Status),
	)

	generationOrDeleteChanged := stage.GenerationOrDeleteDiffers(oldIncident, newIncident)

	return generationOrDeleteChanged || conditionsChanged || requestsChanged
}
