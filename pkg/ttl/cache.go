package ttl

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the options of the cache of the manager of the TTL controller.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}: {Transform: stage.TransformIncident(cachedIncident)},
			&corev1.Node{}:       {Transform: TransformNode},
		},
	}
}

// cachedIncident returns the part of incident that the rules and the collector of the state of the Incidents read.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Spec.NodeUID = incident.Spec.NodeUID

	for _, entry := range incident.Spec.Incidents {
		kept.Spec.Incidents = append(kept.Spec.Incidents, v1alpha1.IncidentEntry{Type: entry.Type,
			Status: entry.Status, LastTransitionTime: entry.LastTransitionTime})
	}

	return kept
}

// TransformNode keeps the name, the UID and the resourceVersion of a Node, or of the metadata of a Node.
func TransformNode(obj any) (any, error) {
	switch node := obj.(type) {
	case *metav1.PartialObjectMetadata:
		return &metav1.PartialObjectMetadata{TypeMeta: node.TypeMeta, ObjectMeta: identity(node.ObjectMeta)}, nil
	case *corev1.Node:
		return &corev1.Node{ObjectMeta: identity(node.ObjectMeta)}, nil
	default:
		return nil, fmt.Errorf("expected a Node, got %T", obj)
	}
}

// identity returns the name, the UID and the resourceVersion of objectMeta.
func identity(objectMeta metav1.ObjectMeta) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: objectMeta.Name, UID: objectMeta.UID, ResourceVersion: objectMeta.ResourceVersion}
}
