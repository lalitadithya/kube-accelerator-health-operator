package incidentcontroller

import (
	"context"
	"fmt"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Name is the name of the controller in the logs and the metrics, and the field manager of its writes.
const Name = "incident-controller"

// Reconciler resolves the faults with autoResolveOnValidation of an Incident after their remediation and validation.
type Reconciler struct {
	// client reads the Incidents from the cache, and applies resolved.
	client client.Client
}

// plan is the change of a pass: the open impacts with autoResolveOnValidation of the selected entry.
type plan struct {
	// entryType is the type of the selected entry.
	entryType v1alpha1.IncidentType
	// open is the number of the impacts to resolve.
	open int
}

// NewReconciler returns a Reconciler that reads the cache and applies with c.
func NewReconciler(c client.Client) *Reconciler {
	return &Reconciler{client: c}
}

// SetupWithManager registers the controller with mgr, with a watch of the Incidents.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		Named(Name).
		For(&v1alpha1.Incident{}).
		Complete(stage.Traced[v1alpha1.Incident](Name, mgr.GetCache(), r))
	if err != nil {
		return fmt.Errorf("failed to build the controller: %w", err)
	}

	return nil
}

// Reconcile runs one pass on the Incident of req: the preconditions, the plan, and the apply of the plan.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	incident := &v1alpha1.Incident{}
	if err := r.client.Get(ctx, req.NamespacedName, incident); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(fmt.Errorf("failed to read the Incident: %w", err))
	}

	if !checkPreconditions(ctx, incident) {
		return reconcile.Result{}, nil
	}

	if err := r.apply(ctx, incident, planOf(incident)); err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to apply the plan: %w", err)
	}

	return reconcile.Result{}, nil
}

// checkPreconditions reports whether the pass goes on: the Incident is not deleted or paused, and is remediated.
func checkPreconditions(ctx context.Context, incident *v1alpha1.Incident) bool {
	logger := klog.FromContext(ctx).WithValues("node", v1alpha1.NodeName(&incident.Spec))

	switch {
	case incident.DeletionTimestamp != nil:
		logger.V(2).Info("Skipped the pass: a prerequisite is not met", "why", "the Incident is deleted")
	case incident.Spec.ResponsePaused:
		logger.V(2).Info("Skipped the pass: a prerequisite is not met", "why", "the response is paused")
	case !stage.Reports(incident, v1alpha1.ConditionRemediated, v1alpha1.ReasonSucceeded):
		logger.V(4).Info("Skipped the pass: a prerequisite is not met", "why",
			"Remediated is not Succeeded at the generation")
	default:
		return true
	}

	return false
}

// planOf returns the plan of the Incident: the open impacts with autoResolveOnValidation of its selected entry.
func planOf(incident *v1alpha1.Incident) plan {
	entry := stage.SelectedEntry(&incident.Spec)
	if entry == nil {
		return plan{}
	}

	p := plan{entryType: entry.Type}

	for _, impact := range entry.Impact {
		if !impact.Resolved && impact.AutoResolveOnValidation {
			p.open++
		}
	}

	return p
}

// apply applies resolved: true to the impacts of the plan as the controller, with force, on the read version only.
func (r *Reconciler) apply(ctx context.Context, incident *v1alpha1.Incident, p plan) error {
	logger := klog.FromContext(ctx).WithValues("node", v1alpha1.NodeName(&incident.Spec))

	if p.open == 0 {
		logger.V(4).Info("No impact to resolve", "failure", p.entryType)

		return nil
	}

	tracing.SetAnnotation(ctx, incident)

	spec := &v1alpha1.IncidentSpec{Incidents: intent(&incident.Spec, p)}
	if _, err := kubeclient.ApplySpec(ctx, r.client, incident, spec, Name, true); err != nil {
		return fmt.Errorf("failed to resolve the impacts of the failure %s of node %s: %w", p.entryType,
			v1alpha1.NodeName(&incident.Spec), err)
	}

	logger.V(2).Info("Resolved the impacts that the validation ended", "failure", p.entryType, "impacts", p.open)

	return nil
}

// intent returns the apply of the plan: resolved on its impacts, and again on each impact that the controller resolved.
func intent(spec *v1alpha1.IncidentSpec, p plan) []v1alpha1.IncidentEntry {
	var entries []v1alpha1.IncidentEntry

	for _, entry := range spec.Incidents {
		var resolved []v1alpha1.Impact

		for _, impact := range entry.Impact {
			if impact.AutoResolveOnValidation && (impact.Resolved || entry.Type == p.entryType) {
				resolved = append(resolved, v1alpha1.Impact{Entity: impact.Entity, Reason: impact.Reason,
					Resolved: true})
			}
		}

		if len(resolved) > 0 {
			entries = append(entries, v1alpha1.IncidentEntry{Type: entry.Type, Impact: resolved})
		}
	}

	return entries
}
