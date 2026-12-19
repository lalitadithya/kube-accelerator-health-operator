package controller

// This file says what the cache of the drain stage keeps. The cache of production and the caches of the specs get the
// same options from CacheOptions.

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

// CacheOptions returns the options of the cache of the manager of the stage, for the drain sections of sections. The
// cache keeps only what the stage reads: see cachedIncident, and the transforms of the pods, the nodes and the claims
// in package informers. It keeps no managed fields.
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

// cachedIncident returns the part of incident that the stage reads. Each cache keeps the part of stage.CachedIncident.
// The stage also reads:
//   - the failures of the spec: a rule of a policy can read each field of a failure;
//   - the drain section, its own section of the status;
//   - the quarantine section, which the stage applies to a copy of the Node before a Node rule reads it. This is a
//     read of the section of another stage.
//
// The cache drops the labels, the annotations, the finalizers, the node UID and the other sections of the status.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Drain = incident.Status.Drain
	kept.Status.Quarantine = incident.Status.Quarantine

	return kept
}
