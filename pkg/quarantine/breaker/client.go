package breaker

import (
	"context"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// customBackoff is the backoff of the retries of a ConfigMap update after a conflict, as in fault-quarantine.
var customBackoff = wait.Backoff{
	Steps:    10,
	Duration: 10 * time.Millisecond,
	Factor:   1.5,
	Jitter:   0.1,
}

// Client reads and writes the cluster for the circuit breakers. It counts all the nodes, and the Incidents whose
// quarantine holds, from the caches of the manager. It keeps the state of each breaker in its ConfigMap. It ports the
// breaker methods of the FaultQuarantineClient of fault-quarantine.
type Client struct {
	cache     client.Reader
	clientset kubernetes.Interface
}

// NewClient returns a Client that counts the nodes and the Incidents of cache, and keeps the state of the breakers in
// ConfigMaps with clientset.
func NewClient(cache client.Reader, clientset kubernetes.Interface) *Client {
	return &Client{cache: cache, clientset: clientset}
}

// GetTotalNodes returns the number of nodes of the cluster, from the node cache.
func (c *Client) GetTotalNodes(ctx context.Context) (int, error) {
	nodes := &v1.NodeList{}
	if err := c.cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}

// GetCordonedNodes returns the number of nodes in quarantine: the Incidents of the cache whose quarantine holds. It
// does not count a cordon of someone else, such as a drain or an upgrade of a driver.
func (c *Client) GetCordonedNodes(ctx context.Context) (int, error) {
	incidents := &v1alpha1.IncidentList{}
	if err := c.cache.List(ctx, incidents, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the Incidents from the cache: %w", err)
	}

	quarantined := 0

	for i := range incidents.Items {
		if v1alpha1.QuarantineHolds(incidents.Items[i].Status.Conditions) {
			quarantined++
		}
	}

	return quarantined, nil
}

// NodeExists reports whether the node is in the node cache.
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

// EnsureCircuitBreakerConfigMap creates the ConfigMap of a breaker with initialStatus and the cursor RESUME, when the
// ConfigMap does not exist. A ConfigMap that it creates gets owner, when owner is not nil. A ConfigMap that exists
// keeps its owners.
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

	cm := &v1.ConfigMap{
		Name: name, Namespace: namespace,
		Data: map[string]string{
			"status": string(initialStatus),
			"cursor": string(CursorModeResume),
		},
	}

	if owner != nil {
		cm.OwnerReferences = []metav1.OwnerReference{*owner}
	}

	_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error creating circuit breaker config map",
			"name", name, "namespace", namespace)

		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

// ReadCircuitBreakerState returns the state in the ConfigMap of a breaker, or "" for a ConfigMap with no data.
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

	return State(cm.Data["status"]), nil
}

// WriteCircuitBreakerState writes state to the ConfigMap of a breaker. It retries after a conflict.
func (c *Client) WriteCircuitBreakerState(
	ctx context.Context, name, namespace string, state State,
) error {
	cmClient := c.clientset.CoreV1().ConfigMaps(namespace)

	return retry.OnError(customBackoff, apierrors.IsConflict, func() error {
		cm, err := cmClient.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			klog.FromContext(ctx).Error(err, "Error getting circuit breaker config map", "name", name,
				"namespace", namespace)

			return err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		cm.Data["status"] = string(state)

		_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		if err != nil {
			klog.FromContext(ctx).Error(err, "Error updating circuit breaker config map", "name", name,
				"namespace", namespace)
		}

		return err
	})
}

// ReadCursorMode returns the cursor in the ConfigMap of a breaker. A ConfigMap with no cursor gives CursorModeResume.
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
