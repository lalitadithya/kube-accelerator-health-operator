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

// maxRequeueInterval is the longest wait before the next pass of an Incident that no TTL rule deletes.
// NVSentinel: janitor/pkg/ttl/ttl.go: maxRequeueInterval
const maxRequeueInterval = time.Hour

// emptyIncidentAge is the age at the delete of an Incident with no impact: its call writes an impact well before.
const emptyIncidentAge = time.Minute

// expired is the check of case 2: no impact at one minute, a released resolved Incident, or no activity for the TTL.
func (r *Reconciler) expired(ctx context.Context, incident *incidentv1alpha1.Incident) bool {
	logger := klog.FromContext(ctx).WithValues("node", incidentv1alpha1.NodeName(&incident.Spec))

	empty := !hasImpact(&incident.Spec) && !r.clock.Now().Before(incident.CreationTimestamp.Add(emptyIncidentAge))
	resolved := incidentv1alpha1.IncidentResolved(&incident.Spec)
	released := stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonUnquarantined)
	inactive := !incident.Spec.ResponsePaused && !r.clock.Now().Before(r.expiry(incident))

	switch {
	case empty:
		logger.V(2).Info("Decided to delete the Incident: it has no impact one minute after its creation, so the call " +
			"that created it ended before its first apply")
	case resolved && released:
		logger.V(2).Info("Decided to delete the Incident: the impacts are resolved, and the quarantine stage released " +
			"the node")
	case inactive:
		logger.V(2).Info("Decided to delete the Incident: it had no activity for the TTL")
	default:
		return false
	}

	return true
}

// deleteExpired is case 2: it deletes the version of the Incident that the pass read, or else waits for the TTL rule.
// NVSentinel: janitor/pkg/ttl/reconciler.go: Reconciler.Reconcile
func (r *Reconciler) deleteExpired(ctx context.Context, cached *incidentv1alpha1.Incident) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)
	uid := cached.UID
	resourceVersion := cached.ResourceVersion

	err := r.client.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		logger.V(4).Info("Did not delete the Incident: it changed or went after the read",
			"node", cached.Name)

		return reconcile.Result{RequeueAfter: r.ttlWait(cached)}, nil
	}

	if err != nil {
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
