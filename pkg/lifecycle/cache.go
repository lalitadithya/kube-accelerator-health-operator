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

// CacheOptions returns the options of the cache of the manager of the lifecycle controller.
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

// TestCacheOptions returns the options of the cache of the test resources in namespace, or in each namespace if empty.
func TestCacheOptions(namespace string) cache.Options {
	options := cache.Options{DefaultTransform: cache.TransformStripManagedFields()}
	if namespace != "" {
		options.DefaultNamespaces = map[string]cache.Config{namespace: {}}
	}

	return options
}

// TransformNode keeps only the name, the UID, the resourceVersion, the creation time and the cordon of a Node.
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

// TransformValidationRequest drops the fields that the reconcilers do not read, but keeps the trace annotation.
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
