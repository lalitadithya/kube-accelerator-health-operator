package ttl

// This file says what the cache of the TTL controller keeps. The cache of production and the caches of the specs get
// the same options from CacheOptions.

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
// stage.CachedIncident. Rule 2 also reads the node UID of the spec, rule 3 the status of each failure, and rule 4 the
// creation time. The collector of the state of the Incidents also reads the type and the time of each failure. The
// cache drops the labels, the annotations, the finalizers, the other fields of the failures, and the sections of the
// status.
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

// TransformNode is the transform of the Nodes in the cache of the controller. The cache holds only the metadata of the
// Nodes, and the controller reads only the name and the UID. The transform keeps them with the resourceVersion, and it
// drops the labels, the annotations and the other metadata. A Node with its spec and status keeps the same fields.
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
