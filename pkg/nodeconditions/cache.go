package nodeconditions

// This file says what the cache of the node condition controller keeps of the Incidents. The cache of production and
// the caches of the specs get the same options from CacheOptions.

import (
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the options of the cache of the manager of the controller. The cache keeps only what the
// controller reads (see cachedIncident and TransformNode), and no managed fields.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}: {Transform: stage.TransformIncident(cachedIncident)},
			&corev1.Node{}:       {Transform: TransformNode},
		},
	}
}

// cachedIncident returns the part of incident that the controller reads. Each cache keeps the part of
// stage.CachedIncident. The controller also reads:
//   - its own finalizer;
//   - the type, the status and the message of each failure;
//   - the entity, the reasons and the action of the first step of the recovery ladder of each impact.
//
// The cache drops the labels, the annotations, the node UID, the later steps of each recovery ladder, and the sections
// of the status.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Finalizers = stage.OwnFinalizer(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)

	for _, entry := range incident.Spec.Incidents {
		cached := v1alpha1.IncidentEntry{Type: entry.Type, Status: entry.Status, Message: entry.Message}

		for _, impact := range entry.Impact {
			cachedImpact := v1alpha1.Impact{Selector: impact.Selector, Reasons: impact.Reasons}
			if len(impact.RecoveryLadder) > 0 {
				cachedImpact.RecoveryLadder = []v1alpha1.RecoveryStep{{Action: impact.RecoveryLadder[0].Action}}
			}

			cached.Impact = append(cached.Impact, cachedImpact)
		}

		kept.Spec.Incidents = append(kept.Spec.Incidents, cached)
	}

	return kept
}
