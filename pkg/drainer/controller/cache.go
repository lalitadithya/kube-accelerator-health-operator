package controller

import (
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the cache options of the stage, which keep only what the stage and its drain sections read.
func CacheOptions(sections *evaluator.Sections) cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}:        {Transform: stage.TransformIncident(cachedIncident)},
			&corev1.Pod{}:               {Transform: informers.PodTransform(sections.PodLabelKeys()...)},
			&corev1.Node{}:              {Transform: informers.NodeTransform(sections.NodeFields())},
			&resourcev1.ResourceClaim{}: {Transform: informers.ResourceClaimTransform},
		},
	}
}

// cachedIncident returns the part of incident that the stage reads: the common part, the failures, the drain section.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Drain = incident.Status.Drain

	return kept
}
