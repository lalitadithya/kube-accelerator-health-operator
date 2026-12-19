// Package lifecycle says what the cache of the lifecycle controller keeps. The controller runs three reconcilers in
// one manager: validation, newnode and gang. The cache of production and the caches of the specs get the same options
// from CacheOptions.
package lifecycle

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// CacheOptions returns the options of the cache of the manager of the lifecycle controller. The cache keeps only what
// the reconcilers read: see gang.TransformPod, TransformNode and TransformValidationRequest. It keeps no managed
// fields. The resources of the tests have a cache of their own (see TestCacheOptions).
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}:                 {Transform: gang.TransformPod()},
			&corev1.Node{}:                {Transform: TransformNode},
			&v1alpha1.ValidationRequest{}: {Transform: TransformValidationRequest},
		},
	}
}

// TestCacheOptions returns the options of the cache of the resources of the tests in namespace. Examples are the Jobs
// and the custom resources of the test runners. The kinds of these resources come from the ValidationTests, and the
// validation reconciler reads the results of a test runner from their fields. So the cache keeps each field but the
// managed fields. An empty namespace is each namespace.
func TestCacheOptions(namespace string) cache.Options {
	options := cache.Options{DefaultTransform: cache.TransformStripManagedFields()}
	if namespace != "" {
		options.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	}

	return options
}

// TransformNode is the transform of the Nodes in the cache of the lifecycle controller. The validation reconciler reads
// only whether a Node exists, and the newnode reconciler logs the creation time and the cordon of a new Node. The
// transform keeps them with the name, the UID and the resourceVersion. It drops the labels, the annotations, the other
// fields of the spec, and the status.
func TransformNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("expected node object, got %T", obj)
	}

	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              node.Name,
			UID:               node.UID,
			ResourceVersion:   node.ResourceVersion,
			CreationTimestamp: node.CreationTimestamp,
		},
		Spec: corev1.NodeSpec{Unschedulable: node.Spec.Unschedulable},
	}, nil
}

// TransformValidationRequest is the transform of the ValidationRequests in the cache of the lifecycle controller. The
// validation reconciler is the controller of the requests: it reads their spec, and it writes their status. The
// transform drops the labels, the annotations, the owner references and the managed fields, which the reconcilers do
// not read. It keeps the annotation of the trace context: a pass continues the trace of the pass that created the
// request (see stage.Traced).
func TransformValidationRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	request.Labels = nil
	request.Annotations = tracing.OnlyAnnotation(request.Annotations)
	request.OwnerReferences = nil
	request.ManagedFields = nil

	return request, nil
}
