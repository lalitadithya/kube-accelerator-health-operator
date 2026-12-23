package preflight

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// newClients returns the client and the cache of the ConfigMaps, with no client rate limit on the admission path.
// NVSentinel: preflight/main.go: setupManager
func newClients(ctx context.Context, base *rest.Config) (client.Client, ctrlcache.Cache, error) {
	config := rest.CopyConfig(base)
	config.QPS = -1

	writer, err := client.New(config, client.Options{})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the client of the writes: %w", err)
	}

	configMaps, err := ctrlcache.New(config, cache.APIServerOptions())
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create the cache: %w", err)
	}

	if _, err := configMaps.GetInformer(ctx, cache.ConfigMapMetadata(), ctrlcache.BlockUntilSynced(false)); err != nil {
		return nil, nil, fmt.Errorf("failed to add the informer of the ConfigMaps to the cache: %w", err)
	}

	return writer, configMaps, nil
}

// Start runs the cache of the ConfigMaps of the webhook until ctx ends, or returns at once with no Preflight rule.
func (w *Webhook) Start(ctx context.Context) error {
	if w.configMaps == nil {
		return nil
	}

	if err := w.configMaps.Start(ctx); err != nil {
		return fmt.Errorf("failed to run the cache of the ConfigMaps of the webhook: %w", err)
	}

	return nil
}

// ensureCACopy writes the CA copy of the namespace when the cache has none, or one with the hash of another CA.
// NVSentinel: preflight/pkg/controller/ca_configmap.go: CABundleSync.ensure
func (w *Webhook) ensureCACopy(ctx context.Context, namespace string) error {
	if err := w.waitForCache(ctx); err != nil {
		return fmt.Errorf("failed to read the CA copy of the namespace %s: %w", namespace, err)
	}

	cached := cache.ConfigMapMetadata()

	err := w.configMaps.Get(ctx, client.ObjectKey{Namespace: namespace, Name: v1alpha1.PreflightCAConfigMap}, cached)
	if apierrors.IsNotFound(err) {
		return w.createCACopy(ctx, namespace)
	}

	if err != nil {
		return fmt.Errorf("failed to read the CA copy of the namespace %s in the cache: %w", namespace, err)
	}

	return w.updateCACopy(ctx, namespace, cached)
}

// updateCACopy writes the CA over the CA copy of the namespace, with the metadata found, when it holds another CA.
// NVSentinel: preflight/pkg/controller/ca_configmap.go: CABundleSync.ensure
func (w *Webhook) updateCACopy(ctx context.Context, namespace string, found *metav1.PartialObjectMetadata) error {
	if found.Annotations[v1alpha1.PreflightCAHashAnnotation] == w.caHash {
		return nil
	}

	if err := apply(ctx, w.client, w.caCopy(namespace)); err != nil {
		return fmt.Errorf("failed to write the CA over the CA copy of another CA: %w", err)
	}

	klog.FromContext(ctx).Info("Wrote the CA over the CA copy of another CA", "configMap", v1alpha1.PreflightCAConfigMap)

	return nil
}

// waitForCache waits for the first list of the cache, for half of the time left of the request at most.
func (w *Webhook) waitForCache(ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
		defer cancel()
	}

	if !w.configMaps.WaitForCacheSync(ctx) {
		return errors.New("the cache of the apiserver has not listed the ConfigMaps of the webhook yet")
	}

	return nil
}

// createCACopy creates the CA copy of the namespace, or updates the copy of another admission that the create finds.
// NVSentinel: preflight/pkg/controller/ca_configmap.go: CABundleSync.ensure
func (w *Webhook) createCACopy(ctx context.Context, namespace string) error {
	found, err := w.createConfigMap(ctx, w.caCopy(namespace))
	if err != nil {
		return fmt.Errorf("failed to create the CA copy of the namespace %s: %w", namespace, err)
	}

	if found != nil {
		return w.updateCACopy(ctx, namespace, found)
	}

	return nil
}

// createConfigMap creates configMap, or after AlreadyExists reads it live, and fails for a ConfigMap with no label.
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.EnsureConfigMap
func (w *Webhook) createConfigMap(ctx context.Context, configMap *corev1.ConfigMap) (*metav1.PartialObjectMetadata,
	error) {
	logger := klog.FromContext(ctx).WithValues("configMap", configMap.Name)

	err := w.client.Create(ctx, configMap, client.FieldOwner(FieldManager))
	if err == nil {
		logger.Info("Created the ConfigMap", "owners", len(configMap.OwnerReferences))

		return nil, nil
	}

	if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("failed to create the ConfigMap %s: %w", configMap.Name, err)
	}

	found := cache.ConfigMapMetadata()
	if err := w.client.Get(ctx, client.ObjectKeyFromObject(configMap), found); err != nil {
		return nil, fmt.Errorf("failed to read the ConfigMap %s, which exists: %w", configMap.Name, err)
	}

	if found.Labels[v1alpha1.PreflightLabel] != "true" {
		return nil, fmt.Errorf("the ConfigMap %s of the namespace %s exists, and the apiserver did not write it",
			configMap.Name, configMap.Namespace)
	}

	logger.V(2).Info("Another admission created the ConfigMap, and the cache does not show it yet")

	return found, nil
}

// caCopy returns the CA copy of the namespace, with no owner: the CA bundle, the label of the cache, and its hash.
// NVSentinel: preflight/pkg/controller/ca_configmap.go: CABundleSync.desired
func (w *Webhook) caCopy(namespace string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        v1alpha1.PreflightCAConfigMap,
			Namespace:   namespace,
			Labels:      map[string]string{v1alpha1.PreflightLabel: "true"},
			Annotations: map[string]string{v1alpha1.PreflightCAHashAnnotation: w.caHash},
		},
		Data: map[string]string{caFile: string(w.ca)},
	}
}
