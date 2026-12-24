package breaker

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	nodes := &corev1.NodeList{}
	if err := c.cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}

// GetCordonedNodes returns the number of nodes in quarantine: the Incidents of the cache whose Quarantined is True.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetCordonedNodes
func (c *Client) GetCordonedNodes(ctx context.Context) (int, error) {
	incidents := &incidentv1alpha1.IncidentList{}
	if err := c.cache.List(ctx, incidents, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the Incidents from the cache: %w", err)
	}

	quarantined := 0

	for i := range incidents.Items {
		conditions := incidents.Items[i].Status.Conditions
		if meta.IsStatusConditionTrue(conditions, incidentv1alpha1.ConditionQuarantined) {
			quarantined++
		}
	}

	return quarantined, nil
}

// EnsureCircuitBreakerConfigMap creates the ConfigMap of a breaker, CLOSED and with owner, when it does not exist.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.EnsureCircuitBreakerConfigMap
func (c *Client) EnsureCircuitBreakerConfigMap(
	ctx context.Context,
	name string,
	namespace string,
	owner *metav1.OwnerReference,
) error {
	logger := klog.FromContext(ctx)
	logger.Info("Ensuring circuit breaker config map", "name", name, "namespace", namespace)

	configMaps := c.clientset.CoreV1().ConfigMaps(namespace)

	_, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		logger.Info("Circuit breaker config map already exists", "name", name, "namespace", namespace)

		return nil
	}

	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	configMap := stateConfigMap(name, namespace, StateClosed, owner)

	_, err = configMaps.Apply(ctx, configMap, metav1.ApplyOptions{FieldManager: fieldManager})
	if err != nil {
		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

// stateConfigMap returns the apply of the state, the cursor RESUME and the owner of the ConfigMap of a breaker.
func stateConfigMap(
	name string,
	namespace string,
	state State,
	owner *metav1.OwnerReference,
) *corev1ac.ConfigMapApplyConfiguration {
	configMap := corev1ac.ConfigMap(name, namespace).WithData(map[string]string{
		StatusKey: string(state),
		"cursor":  string(CursorModeResume),
	})

	if owner != nil {
		configMap.WithOwnerReferences(metav1ac.OwnerReference().
			WithAPIVersion(owner.APIVersion).
			WithKind(owner.Kind).
			WithName(owner.Name).
			WithUID(owner.UID).
			WithController(ptr.Deref(owner.Controller, false)).
			WithBlockOwnerDeletion(ptr.Deref(owner.BlockOwnerDeletion, false)))
	}

	return configMap
}

// ReadCircuitBreakerState returns the state in the ConfigMap of a breaker, or "" for a ConfigMap with no state.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCircuitBreakerState
func (c *Client) ReadCircuitBreakerState(ctx context.Context, name, namespace string) (State, error) {
	klog.FromContext(ctx).Info("Reading circuit breaker state from config map", "name", name, "namespace", namespace)

	configMaps := c.clientset.CoreV1().ConfigMaps(namespace)

	configMap, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	return State(configMap.Data[StatusKey]), nil
}

// WriteCircuitBreakerState writes state to the ConfigMap of a breaker with one forced apply that carries its UID.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.WriteCircuitBreakerState
func (c *Client) WriteCircuitBreakerState(
	ctx context.Context,
	name string,
	namespace string,
	state State,
	owner *metav1.OwnerReference,
) error {
	configMaps := c.clientset.CoreV1().ConfigMaps(namespace)

	current, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	configMapHasOwner := false

	for _, reference := range current.OwnerReferences {
		if owner != nil && reference.UID == owner.UID {
			configMapHasOwner = true

			break
		}
	}

	if !configMapHasOwner {
		owner = nil
	}

	configMap := stateConfigMap(name, namespace, state, owner).WithUID(current.UID)

	_, err = configMaps.Apply(ctx, configMap, metav1.ApplyOptions{FieldManager: fieldManager, Force: true})
	if err != nil {
		return fmt.Errorf("failed to apply the state to config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

// ReadCursorMode returns the cursor in the ConfigMap of a breaker. A ConfigMap with no cursor gives CursorModeResume.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCursorMode
func (c *Client) ReadCursorMode(ctx context.Context, name, namespace string) (CursorMode, error) {
	configMaps := c.clientset.CoreV1().ConfigMaps(namespace)

	configMap, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return CursorModeResume, fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	cursor := configMap.Data["cursor"]
	if cursor == "" {
		return CursorModeResume, nil
	}

	return CursorMode(cursor), nil
}
