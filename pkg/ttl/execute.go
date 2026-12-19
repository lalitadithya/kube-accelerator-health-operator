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

// execute is step 4. It applies the decision as it is: it deletes the Incident when the decision has a rule, and reads
// nothing again to check the rule. When the pass deletes nothing, it returns the wait until the time of rule 4, at
// most maxRequeueInterval. After that time, the event of the newer version of the Incident queues the next pass.
// NVSentinel: janitor/pkg/ttl/ttl.go: Process
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident, d decision) (time.Duration, error) {
	if d.rule != noRule {
		deleted, err := r.deleteDecided(ctx, incident, d)
		if err != nil || deleted {
			return 0, err
		}
	}

	return min(max(d.expiry.Sub(r.clock.Now()), 0), maxRequeueInterval), nil
}

// deleteDecided deletes the version of the Incident that the decision read. The delete is conditional on the UID and
// the resourceVersion of that version. Thus the API server refuses it when the incident service or a stage wrote the
// Incident after the read, also when the cache was behind. A conflict or a NotFound ends the pass with no error: the
// event of the write queues the next pass, which decides again. With the default propagation, the garbage collector
// deletes the requests that the Incident controls. It reports whether it deleted the Incident.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.deleteIfIdle
func (r *Reconciler) deleteDecided(ctx context.Context, cached *v1alpha1.Incident, d decision) (bool, error) {
	uid, resourceVersion := cached.UID, cached.ResourceVersion

	// Exception to the server-side apply: a delete has no apply. Its preconditions keep it off a newer version.
	err := r.client.Delete(ctx, cached, client.Preconditions{UID: &uid, ResourceVersion: &resourceVersion})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to delete the Incident %s: %w", cached.Name, err)
	}

	deletions.WithLabelValues(ruleLabels[d.rule]).Inc()
	klog.FromContext(ctx).V(2).Info("Deleted the Incident", "node", cached.Name, "uid", uid, "why", string(d.rule))

	return true, nil
}
