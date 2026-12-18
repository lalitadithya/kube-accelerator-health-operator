package ttl

// This file is step 4 of a pass: the delete of the Incident, or the requeue at the time of rule 4.

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// maxRequeueInterval is the longest wait before the next pass of an Incident that the pass does not delete. Thus a
// change of the clock applies within this time.
// NVSentinel: janitor/pkg/ttl/ttl.go: maxRequeueInterval
const maxRequeueInterval = time.Hour

// execute is step 4. It deletes the Incident when the decision has a rule. When the pass deletes nothing, it returns
// the wait until the time of rule 4, at most maxRequeueInterval. After that time, the event of the newer version of the
// Incident queues the next pass.
// NVSentinel: janitor/pkg/ttl/ttl.go: Process
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident, d decision) (time.Duration, error) {
	if d.rule != noRule {
		deleted, err := r.deleteIfMatches(ctx, incident, d)
		if err != nil || deleted {
			return 0, err
		}
	}

	return min(max(d.expiry.Sub(r.clock.Now()), 0), maxRequeueInterval), nil
}

// deleteIfMatches deletes the Incident that the decision read, after a read from the API server confirms the decision
// (see liveMatches). The delete is conditional on the UID and the resourceVersion of that version. Thus it fails when
// the incident service or a stage wrote the Incident in between. A conflict or a NotFound ends the pass with no error:
// the event of the write queues the next pass. With the default propagation, the garbage collector deletes the
// requests that the Incident controls. It reports whether it deleted the Incident.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.deleteIfIdle
func (r *Reconciler) deleteIfMatches(ctx context.Context, cached *v1alpha1.Incident, d decision) (bool, error) {
	confirmed, err := r.liveMatches(ctx, cached, d)
	if err != nil || !confirmed {
		return false, err
	}

	uid, resourceVersion := cached.UID, cached.ResourceVersion

	// Exception to the server-side apply: a delete has no apply. Its preconditions keep it off a newer version.
	err = r.client.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to delete the Incident %s: %w", cached.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Deleted the Incident", "node", cached.Name, "uid", uid, "why", string(d.rule))

	return true, nil
}

// liveMatches reads the Incident from the API server. It reports true when the API server has the version that the
// decision read: the same UID and resourceVersion. The rule of the decision must also match that version. A newer
// version stays: its event queues the next pass.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.liveIsIdle
func (r *Reconciler) liveMatches(ctx context.Context, cached *v1alpha1.Incident, d decision) (bool, error) {
	live := &v1alpha1.Incident{}
	if err := r.live.Get(ctx, client.ObjectKeyFromObject(cached), live); err != nil {
		return false, client.IgnoreNotFound(err)
	}

	if live.UID != cached.UID || live.ResourceVersion != cached.ResourceVersion {
		return false, nil
	}

	return d.matches(d.rule, live, r.clock.Now()), nil
}
