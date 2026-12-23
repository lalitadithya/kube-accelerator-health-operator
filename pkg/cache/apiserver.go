package cache

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// APIServerOptions returns the options of the cache of the apiserver: the metadata of the ConfigMaps of the webhook.
func APIServerOptions() ctrlcache.Options {
	return ctrlcache.Options{
		DefaultTransform: ctrlcache.TransformStripManagedFields(),
		ByObject: map[client.Object]ctrlcache.ByObject{
			// needed by preflight: the CA copies and the gang ConfigMaps, which have the label of the webhook
			ConfigMapMetadata(): {Label: labels.SelectorFromSet(labels.Set{v1alpha1.PreflightLabel: "true"})},
		},
	}
}

// ConfigMapMetadata returns an empty metadata object of a ConfigMap: the kind of the cache of the apiserver.
func ConfigMapMetadata() *metav1.PartialObjectMetadata {
	obj := &metav1.PartialObjectMetadata{}
	obj.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ConfigMap"))

	return obj
}
