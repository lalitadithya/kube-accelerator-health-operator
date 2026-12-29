package cache

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// NodeMetadata returns empty metadata of a Node: the object of the Node cache of the apiserver and of its reads.
func NodeMetadata() *metav1.PartialObjectMetadata {
	metadata := &metav1.PartialObjectMetadata{}
	metadata.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node"))

	return metadata
}

// NodeMetadataOptions returns the options of the Node cache of the apiserver: a watch of the metadata of the Nodes.
func NodeMetadataOptions() ctrlcache.Options {
	return ctrlcache.Options{
		ByObject: map[client.Object]ctrlcache.ByObject{
			NodeMetadata(): {Transform: nodeMetadataTransform},
		},
	}
}

// nodeMetadataTransform keeps the name, the UID and the resourceVersion of the metadata of a Node, and copies none.
// NVSentinel: health-monitors/nic-health-monitor/pkg/nodeuid/nodeuid.go: nodeUIDTransform
func nodeMetadataTransform(obj any) (any, error) {
	metadata, ok := obj.(*metav1.PartialObjectMetadata)
	if !ok {
		return nil, fmt.Errorf("expected the metadata of a Node, got %T", obj)
	}

	// needed by the incident service of the apiserver: the UID of the Node of a call
	kept := &metav1.PartialObjectMetadata{
		TypeMeta: metadata.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            metadata.Name,
			UID:             metadata.UID,
			ResourceVersion: metadata.ResourceVersion,
		},
	}

	return kept, nil
}
