package controller

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// expired reports whether to reap incident: no impact at one minute, unquarantined and resolved, or inactive.
func (r *Reconciler) expired(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx).WithValues("node", incident.Spec.NodeMeta.Name)

	empty := !hasImpact(&incident.Spec) && !r.clock.Now().Before(incident.CreationTimestamp.Add(emptyIncidentAge))
	resolved := incidentv1alpha1.IncidentResolved(&incident.Spec)
	unquarantined := stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined)
	inactive := !incident.Spec.ResponsePaused && !r.clock.Now().Before(r.expiry(incident))

	switch {
	case empty:
		logger.V(2).Info("Decided to delete the Incident: it has no impact one minute after its creation, so the call " +
			"that created it ended before its first apply")
	case resolved && unquarantined:
		logger.V(2).Info("Decided to delete the Incident: the impacts are resolved, and the quarantine stage unquarantined " +
			"the node")
	case inactive:
		logger.V(2).Info("Decided to delete the Incident: it had no activity for the TTL")
	default:
		return false
	}

	return true
}

// reap deletes the version of the Incident that the reconcile read, or else waits for the TTL rule.
// NVSentinel: janitor/pkg/ttl/reconciler.go: Reconciler.Reconcile
func (r *Reconciler) reap(ctx context.Context, cached *incidentv1alpha1.Incident) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	uid := cached.UID
	resourceVersion := cached.ResourceVersion

	err := r.client.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			logger.V(4).Info("Did not delete the Incident: it changed or went after the read",
				"node", cached.Name)

			return reconcile.Result{RequeueAfter: r.ttlWait(cached)}, nil
		}

		return reconcile.Result{}, fmt.Errorf("failed to delete the Incident %s: %w", cached.Name, err)
	}

	deletions.Inc()
	logger.V(2).Info("Deleted the Incident",
		"node", cached.Name,
		"uid", uid)

	return reconcile.Result{}, nil
}

// expiry returns the time of the TTL rule: the newest transition of a stage condition, or else the creation, plus ttl.
func (r *Reconciler) expiry(incident *incidentv1alpha1.Incident) time.Time {
	last := incident.CreationTimestamp.Time

	for _, condition := range incident.Status.Conditions {
		if condition.LastTransitionTime.After(last) {
			last = condition.LastTransitionTime.Time
		}
	}

	return last.Add(r.ttl)
}

// ttlWait returns the wait until the rule of no impact or of the TTL can match, at most maxRequeueInterval, else 0.
// NVSentinel: janitor/pkg/ttl/ttl.go: Process
func (r *Reconciler) ttlWait(incident *incidentv1alpha1.Incident) time.Duration {
	deadline := r.expiry(incident)

	empty := !hasImpact(&incident.Spec)
	if empty {
		deadline = incident.CreationTimestamp.Add(emptyIncidentAge)
	}

	return min(max(deadline.Sub(r.clock.Now()), 0), maxRequeueInterval)
}

// hasImpact reports whether an entry of spec has an impact, unresolved or resolved.
func hasImpact(spec *incidentv1alpha1.IncidentSpec) bool {
	for _, entry := range spec.Incidents {
		if len(entry.Impact) > 0 {
			return true
		}
	}

	return false
}
