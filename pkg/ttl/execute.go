package ttl

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// maxRequeueInterval is the longest wait before the next pass of an Incident that the pass does not delete.
// NVSentinel: janitor/pkg/ttl/ttl.go: maxRequeueInterval
const maxRequeueInterval = time.Hour

// execute is step 4: it deletes the Incident for the rule of the decision, or returns the wait until rule 4.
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

// deleteDecided deletes the version of the Incident that the pass read, and reports whether it deleted the Incident.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: nodeHealthReconciler.deleteIfIdle
func (r *Reconciler) deleteDecided(ctx context.Context, cached *v1alpha1.Incident, d decision) (bool, error) {
	uid, resourceVersion := cached.UID, cached.ResourceVersion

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
