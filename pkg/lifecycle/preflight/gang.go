package preflight

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
)

// writeConfigMaps writes the gang ConfigMap of a pod in a gang, and then the CA copy of the namespace.
// NVSentinel: preflight/pkg/webhook/handler.go: Handler.mutate
func (w *Webhook) writeConfigMaps(ctx context.Context, namespace string, gangCtx *GangContext) error {
	if gangCtx != nil {
		if err := w.ensureGangConfigMap(ctx, namespace, gangCtx); err != nil {
			return fmt.Errorf("failed to write the gang ConfigMap: %w", err)
		}
	}

	if err := w.ensureCACopy(ctx, namespace); err != nil {
		return fmt.Errorf("failed to write the CA copy: %w", err)
	}

	return nil
}

// ensureGangConfigMap creates a gang ConfigMap that the cache does not show, with its PodGroup as owner if it exists.
// NVSentinel: preflight/pkg/controller/gang_controller.go: GangController.RegisterPod
// NVSentinel: preflight/pkg/gang/coordinator/coordinator.go: Coordinator.EnsureConfigMap
func (w *Webhook) ensureGangConfigMap(ctx context.Context, namespace string, gangCtx *GangContext) error {
	if err := w.waitForCache(ctx); err != nil {
		return fmt.Errorf("failed to read the gang ConfigMap %s: %w", gangCtx.ConfigMapName, err)
	}

	err := w.configMaps.Get(ctx, client.ObjectKey{Namespace: namespace, Name: gangCtx.ConfigMapName},
		cache.ConfigMapMetadata())
	if err == nil {
		return nil
	}

	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to read the gang ConfigMap %s in the cache: %w", gangCtx.ConfigMapName, err)
	}

	owner, err := w.gangOwner(ctx, namespace, gangCtx)
	if err != nil {
		return fmt.Errorf("failed to find the owner of the gang ConfigMap %s: %w", gangCtx.ConfigMapName, err)
	}

	if _, err := w.createConfigMap(ctx, gang.NewConfigMap(namespace, gangCtx.GangID, owner)); err != nil {
		return fmt.Errorf("failed to create the gang ConfigMap %s: %w", gangCtx.ConfigMapName, err)
	}

	return nil
}

// gangOwner reads the PodGroup of the gang, and returns the reference to it, or nil while the PodGroup does not exist.
// NVSentinel: preflight/pkg/gang/discoverer/podgroup.go: PodGroupDiscoverer.OwnerReference
func (w *Webhook) gangOwner(ctx context.Context, namespace string, gangCtx *GangContext) (*metav1.OwnerReference,
	error) {
	podGroup, err := w.gangs[gangCtx.Rule.Name].PodGroup(ctx, w.client, w.client.RESTMapper(), namespace,
		gangCtx.PodGroup)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).V(2).Info("The PodGroup of the gang does not exist yet, so the gang ConfigMap gets no "+
			"owner, and the preflight controller sets it", "podGroup", gangCtx.PodGroup)

		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the PodGroup of the gang: %w", err)
	}

	return gang.OwnerReference(podGroup), nil
}
