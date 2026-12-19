package breaker

import (
	"context"
	"fmt"
	"slices"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

// Client reads and writes the cluster for the circuit breakers. It counts all the nodes, and the Incidents whose
// quarantine holds, from the caches of the manager. It keeps the state of each breaker in its ConfigMap. It has only
// the breaker methods.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient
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
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetTotalNodes
func (c *Client) GetTotalNodes(ctx context.Context) (int, error) {
	nodes := &v1.NodeList{}
	if err := c.cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}

// GetCordonedNodes returns the number of nodes in quarantine: the Incidents of the cache whose quarantine holds. It
// does not count a cordon of someone else, such as a drain or an upgrade of a driver.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.GetCordonedNodes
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

// EnsureCircuitBreakerConfigMap creates the ConfigMap of a breaker with initialStatus and the cursor RESUME, when the
// ConfigMap does not exist. A ConfigMap that it creates gets owner, when owner is not nil. A ConfigMap that exists
// keeps its owners and its state. The create is a server-side apply of the field manager of the quarantine controller.
// The apply does not force, so it fails on a ConfigMap that someone else creates after the read.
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

// stateConfigMap returns the apply of the fields of the ConfigMap of a breaker that the quarantine controller owns:
// the state, the cursor RESUME, and the reference to owner when owner is not nil. Each apply carries all of them,
// because an apply removes a field that its field manager owns and leaves out.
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

// WriteCircuitBreakerState writes state to the ConfigMap of a breaker with a server-side apply. The apply forces the
// ownership of the state, so an operator who reset the state does not make it conflict. It does not retry: the pass
// returns the error, and the next write goes on.
//
// The read before the apply gives the UID of the ConfigMap. The apply carries the UID, so it never creates a
// ConfigMap that the garbage collector deleted: it returns NotFound for a ConfigMap that is gone. The apply keeps the
// reference to owner only when the ConfigMap has it, so a ConfigMap of an earlier start keeps no owner.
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
