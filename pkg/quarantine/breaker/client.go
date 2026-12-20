package breaker

import (
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fieldManager is the field manager of the applies of the ConfigMaps: the name of the quarantine controller.
const fieldManager = "quarantine"

// Client counts the nodes and the quarantines for the circuit breakers, and keeps their state in their ConfigMaps.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient
type Client struct {
	// cache is the cache of the manager, which holds the Nodes and the Incidents.
	cache client.Reader
	// clientset reads and writes the ConfigMaps of the breakers.
	clientset kubernetes.Interface
}

// NewClient returns a Client that counts from cache, and reads and writes the ConfigMaps with clientset.
func NewClient(cache client.Reader, clientset kubernetes.Interface) *Client {
	return &Client{cache: cache, clientset: clientset}
}

// GetTotalNodes returns the number of nodes of the cluster, from the node cache.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetTotalNodes
func (c *Client) GetTotalNodes(ctx context.Context) (int, error) {
	nodes := &v1.NodeList{}
	if err := c.cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}

// GetCordonedNodes returns the number of nodes in quarantine: the Incidents of the cache whose Quarantined is True.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetCordonedNodes
func (c *Client) GetCordonedNodes(ctx context.Context) (int, error) {
	incidents := &v1alpha1.IncidentList{}
	if err := c.cache.List(ctx, incidents, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the Incidents from the cache: %w", err)
	}

	quarantined := 0

	for i := range incidents.Items {
		if meta.IsStatusConditionTrue(incidents.Items[i].Status.Conditions, v1alpha1.ConditionQuarantined) {
			quarantined++
		}
	}

	return quarantined, nil
}

// NodeExists reports whether the node is in the node cache.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.NodeExists
func (c *Client) NodeExists(ctx context.Context, name string) (bool, error) {
	err := c.cache.Get(ctx, client.ObjectKey{Name: name}, &v1.Node{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to get node %s from the cache: %w", name, err)
	}

	return true, nil
}

// EnsureCircuitBreakerConfigMap creates the ConfigMap of a breaker with initialStatus and owner when it does not exist.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.EnsureCircuitBreakerConfigMap
func (c *Client) EnsureCircuitBreakerConfigMap(ctx context.Context,
	name, namespace string, initialStatus State, owner *metav1.OwnerReference) error {
	klog.FromContext(ctx).Info("Ensuring circuit breaker config map",
		"name", name, "namespace", namespace, "initialStatus", initialStatus)

	cmClient := c.clientset.CoreV1().ConfigMaps(namespace)

	_, err := cmClient.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		klog.FromContext(ctx).Info("Circuit breaker config map already exists", "name", name, "namespace", namespace)
		return nil
	}

	if !apierrors.IsNotFound(err) {
		klog.FromContext(ctx).Error(err, "Error getting circuit breaker config map", "name", name,
			"namespace", namespace)

		return fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	cm := stateConfigMap(name, namespace, initialStatus, owner)

	_, err = cmClient.Apply(ctx, cm, metav1.ApplyOptions{FieldManager: fieldManager})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error creating circuit breaker config map",
			"name", name, "namespace", namespace)

		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

// stateConfigMap returns the apply of the state, the cursor RESUME and the owner of the ConfigMap of a breaker.
func stateConfigMap(name, namespace string, state State,
	owner *metav1.OwnerReference) *corev1ac.ConfigMapApplyConfiguration {
	cm := corev1ac.ConfigMap(name, namespace).WithData(map[string]string{
		StatusKey: string(state),
		"cursor":  string(CursorModeResume),
	})

	if owner != nil {
		cm.WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(owner.APIVersion).
			WithKind(owner.Kind).
			WithName(owner.Name).
			WithUID(owner.UID).
			WithController(ptr.Deref(owner.Controller, false)).
			WithBlockOwnerDeletion(ptr.Deref(owner.BlockOwnerDeletion, false)))
	}

	return cm
}

// ReadCircuitBreakerState returns the state in the ConfigMap of a breaker, or "" for a ConfigMap with no data.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCircuitBreakerState
func (c *Client) ReadCircuitBreakerState(
	ctx context.Context, name, namespace string,
) (State, error) {
	klog.FromContext(ctx).Info("Reading circuit breaker state from config map",
		"name", name, "namespace", namespace)

	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return "", nil
	}

	return State(cm.Data[StatusKey]), nil
}

// WriteCircuitBreakerState writes state to the ConfigMap of a breaker with one forced apply that carries its UID.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.WriteCircuitBreakerState
func (c *Client) WriteCircuitBreakerState(
	ctx context.Context, name, namespace string, state State, owner *metav1.OwnerReference,
) error {
	cmClient := c.clientset.CoreV1().ConfigMaps(namespace)

	current, err := cmClient.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error getting circuit breaker config map", "name", name,
			"namespace", namespace)

		return err
	}

	if owner != nil && !slices.ContainsFunc(current.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return ref.UID == owner.UID
	}) {
		owner = nil
	}

	_, err = cmClient.Apply(ctx, stateConfigMap(name, namespace, state, owner).WithUID(current.UID),
		metav1.ApplyOptions{FieldManager: fieldManager, Force: true})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error updating circuit breaker config map", "name", name,
			"namespace", namespace)
	}

	return err
}

// ReadCursorMode returns the cursor in the ConfigMap of a breaker. A ConfigMap with no cursor gives CursorModeResume.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCursorMode
func (c *Client) ReadCursorMode(
	ctx context.Context, name, namespace string,
) (CursorMode, error) {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return CursorModeResume, fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return CursorModeResume, nil
	}

	cursor := cm.Data["cursor"]
	if cursor == "" {
		return CursorModeResume, nil
	}

	return CursorMode(cursor), nil
}
