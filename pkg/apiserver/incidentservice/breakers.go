package incidentservice

// This file reads the states of the circuit breakers for the safeguards: the quarantine stage keeps the state of each
// breaker in a ConfigMap of its namespace.

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// BreakerWatch is an informer of the ConfigMaps of the namespace of the circuit breakers, and the states that its cache
// gives. The cache keeps only the name and the state of each ConfigMap. A request reads the cache, and makes no read of
// the kube-apiserver.
type BreakerWatch struct {
	factory  informers.SharedInformerFactory
	informer cache.SharedIndexInformer
	lister   corev1listers.ConfigMapNamespaceLister
}

var _ BreakerStates = &BreakerWatch{}

// NewBreakerWatch returns the watch of the ConfigMaps of namespace, with clientset. Run starts it.
func NewBreakerWatch(clientset kubernetes.Interface, namespace string) *BreakerWatch {
	factory := informers.NewSharedInformerFactoryWithOptions(clientset, 0, informers.WithNamespace(namespace),
		informers.WithTransform(breakerState))
	configMaps := factory.Core().V1().ConfigMaps()

	return &BreakerWatch{factory: factory, informer: configMaps.Informer(),
		lister: configMaps.Lister().ConfigMaps(namespace)}
}

// Run runs the informer until ctx ends, and then stops it.
func (w *BreakerWatch) Run(ctx context.Context) {
	w.factory.Start(ctx.Done())
	<-ctx.Done()
	w.factory.Shutdown()
}

// HasSynced reports whether the cache has the ConfigMaps of the first list.
func (w *BreakerWatch) HasSynced() bool {
	return w.informer.HasSynced()
}

// Tripped implements BreakerStates. Until the cache has synced, no breaker is TRIPPED.
func (w *BreakerWatch) Tripped(configMap string) bool {
	if !w.HasSynced() {
		return false
	}

	cm, err := w.lister.Get(configMap)

	return err == nil && cm.Data[breaker.StatusKey] == string(breaker.StateTripped)
}

// breakerState is the transform of the informer: it keeps the name, the namespace and the state of a ConfigMap.
func breakerState(obj any) (any, error) {
	configMap, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return obj, nil
	}

	kept := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: configMap.Name, Namespace: configMap.Namespace,
		ResourceVersion: configMap.ResourceVersion}}
	if state, found := configMap.Data[breaker.StatusKey]; found {
		kept.Data = map[string]string{breaker.StatusKey: state}
	}

	return kept, nil
}
