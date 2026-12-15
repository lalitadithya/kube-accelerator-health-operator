package controller

// This file connects the circuit breakers of the QuarantinePolicies to the quarantine stage: setupCircuitBreaker and
// initializeCircuitBreaker of the initializer of fault-quarantine, the breaker methods of its FaultQuarantineClient,
// and breakerStops and recordCordonEventInCircuitBreaker of its reconciler. Each breaker keeps its state in a
// ConfigMap, as the breaker of fault-quarantine does, and an operator resets it the same way: set the status of the
// ConfigMap to CLOSED, and restart the controller. A breaker counts every node of the cluster, in place of the nodes
// with the GPU node label, and the Incidents whose quarantine holds, in place of the nodes with the quarantine
// annotation.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// namedBreaker is a circuit breaker with the name of its ConfigMap, for the logs.
type namedBreaker struct {
	breaker.CircuitBreaker

	configMap string
}

// ConfigMapName returns the name of the ConfigMap of the state of a circuit breaker: circuit-breaker, the name of the
// ConfigMap of fault-quarantine, with the names of the policy and of the breaker.
func ConfigMapName(policy, circuitBreaker string) string {
	return "circuit-breaker-" + policy + "-" + circuitBreaker
}

// loadCircuitBreakers creates the circuit breakers of the policies (setupCircuitBreaker and initializeCircuitBreaker
// of fault-quarantine), with the state that the ConfigMap of each breaker keeps in namespace. A breaker that selects
// its nodes with match is not supported yet, nor is the cursor CREATE of a reset: both are errors, so the controller
// does not start.
func loadCircuitBreakers(ctx context.Context, policies []v1alpha1.QuarantinePolicy, k8sClient *breakerClient,
	namespace string) ([]namedBreaker, error) {
	var (
		breakers []namedBreaker
		errs     []error
	)

	for i := range policies {
		policy := &policies[i]

		for _, cb := range policy.Spec.CircuitBreakers {
			nb, err := initializeCircuitBreaker(ctx, policy.Name, cb, k8sClient, namespace)
			if err != nil {
				errs = append(errs, fmt.Errorf("QuarantinePolicy %s, circuit breaker %s: %w", policy.Name, cb.Name, err))

				continue
			}

			breakers = append(breakers, nb)
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize all circuit breakers: %w", err)
	}

	return breakers, nil
}

// initializeCircuitBreaker creates one circuit breaker (initializeCircuitBreaker of fault-quarantine). Its limits are
// the bounds of fault-quarantine: maxQuarantinedInWindow is percentage or maxNodes, and maxQuarantined is
// maxCordonedPercentage or maxCordonedNodes.
func initializeCircuitBreaker(ctx context.Context, policy string, cb v1alpha1.CircuitBreaker,
	k8sClient *breakerClient, namespace string) (namedBreaker, error) {
	if cb.Match != nil {
		return namedBreaker{}, errors.New("match is not supported yet: a circuit breaker guards every node of the " +
			"cluster")
	}

	cfg := breaker.Config{
		Window:             defaultWindow,
		K8sClient:          k8sClient,
		ConfigMapName:      ConfigMapName(policy, cb.Name),
		ConfigMapNamespace: namespace,
	}

	if errs := validation.IsDNS1123Subdomain(cfg.ConfigMapName); len(errs) > 0 {
		return namedBreaker{}, fmt.Errorf("the name of its ConfigMap, %s, is not valid: %s", cfg.ConfigMapName,
			strings.Join(errs, ", "))
	}

	if cb.Window != nil {
		cfg.Window = cb.Window.Duration
	}

	var err error

	if cfg.TripPercentage, cfg.TripMaxNodes, err = limit(cb.MaxQuarantinedInWindow); err != nil {
		return namedBreaker{}, fmt.Errorf("maxQuarantinedInWindow: %w", err)
	}

	if cfg.TripMaxCordonedPercentage, cfg.TripMaxCordonedNodes, err = limit(cb.MaxQuarantined); err != nil {
		return namedBreaker{}, fmt.Errorf("maxQuarantined: %w", err)
	}

	klog.FromContext(ctx).Info("Initializing circuit breaker",
		"configMap", cfg.ConfigMapName,
		"namespace", namespace,
		"percentage", cfg.TripPercentage,
		"maxNodes", cfg.TripMaxNodes,
		"maxCordonedNodes", cfg.TripMaxCordonedNodes,
		"maxCordonedPercentage", cfg.TripMaxCordonedPercentage,
		"duration", cfg.Window)

	b, err := breaker.NewSlidingWindowBreaker(ctx, cfg)
	if err != nil {
		return namedBreaker{}, fmt.Errorf("failed to initialize circuit breaker: %w", err)
	}

	// The cursor CREATE asks fault-quarantine for a new report of each open fault after a reset. The Incidents keep no
	// reports, so the quarantine stage only resumes with the failures that are open.
	mode, err := b.GetCursorMode(ctx)
	if err != nil {
		return namedBreaker{}, fmt.Errorf("failed to read cursor mode: %w", err)
	}

	if mode != breaker.CursorModeResume {
		return namedBreaker{}, fmt.Errorf("the cursor %s of the ConfigMap %s is not supported: set it to %s",
			mode, cfg.ConfigMapName, breaker.CursorModeResume)
	}

	return namedBreaker{CircuitBreaker: b, configMap: cfg.ConfigMapName}, nil
}

// defaultWindow is the window of a breaker with no window: the default of the CRD, and of fault-quarantine.
const defaultWindow = 5 * time.Minute

// limit returns a limit of a breaker as a percentage or as a number of nodes, for the bounds of fault-quarantine. An
// unset limit gives neither.
func limit(value *intstr.IntOrString) (percentage float64, nodes int, err error) {
	switch {
	case value == nil:
		return 0, 0, nil
	case value.Type == intstr.Int:
		return 0, value.IntValue(), nil
	default:
		number, found := strings.CutSuffix(value.StrVal, "%")
		if !found {
			return 0, 0, fmt.Errorf("%q is neither a number of nodes nor a percentage", value.StrVal)
		}

		percentage, err := strconv.ParseFloat(number, 64)
		if err != nil || math.IsNaN(percentage) {
			return 0, 0, fmt.Errorf("%q is not a percentage", value.StrVal)
		}

		return percentage, 0, nil
	}
}

// customBackoff is the backoff of the retries of a ConfigMap update after a conflict, as in fault-quarantine.
var customBackoff = wait.Backoff{
	Steps:    10,
	Duration: 10 * time.Millisecond,
	Factor:   1.5,
	Jitter:   0.1,
}

// breakerClient is the K8sClientOperations of the circuit breakers (the breaker methods of the FaultQuarantineClient
// of fault-quarantine). It counts the nodes and the quarantines from the caches of the manager, and keeps the state of
// each breaker in its ConfigMap.
type breakerClient struct {
	cache     client.Reader
	clientset kubernetes.Interface
}

// GetTotalNodes returns the number of nodes of the cluster, from the node cache.
func (c *breakerClient) GetTotalNodes(ctx context.Context) (int, error) {
	nodes := &v1.NodeList{}
	if err := c.cache.List(ctx, nodes, client.UnsafeDisableDeepCopy); err != nil {
		return 0, fmt.Errorf("failed to list the nodes from the cache: %w", err)
	}

	return len(nodes.Items), nil
}

// GetCordonedNodes returns how many nodes the quarantine stage currently holds quarantined: the Incidents whose
// quarantine holds, from the Incident cache. Nodes cordoned by anything else are not counted, so an unrelated drain or
// a GPU operator upgrade does not consume the budget.
func (c *breakerClient) GetCordonedNodes(ctx context.Context) (int, error) {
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
func (c *breakerClient) NodeExists(ctx context.Context, name string) (bool, error) {
	err := c.cache.Get(ctx, client.ObjectKey{Name: name}, &v1.Node{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("failed to get node %s from the cache: %w", name, err)
	}

	return true, nil
}

func (c *breakerClient) EnsureCircuitBreakerConfigMap(ctx context.Context,
	name, namespace string, initialStatus breaker.State) error {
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
			"cursor": string(breaker.CursorModeResume),
		},
	}

	_, err = cmClient.Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error creating circuit breaker config map",
			"name", name, "namespace", namespace)

		return fmt.Errorf("failed to create config map %s in namespace %s: %w", name, namespace, err)
	}

	return nil
}

func (c *breakerClient) ReadCircuitBreakerState(
	ctx context.Context, name, namespace string,
) (breaker.State, error) {
	klog.FromContext(ctx).Info("Reading circuit breaker state from config map",
		"name", name, "namespace", namespace)

	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return "", nil
	}

	return breaker.State(cm.Data["status"]), nil
}

func (c *breakerClient) WriteCircuitBreakerState(
	ctx context.Context, name, namespace string, state breaker.State,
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

func (c *breakerClient) ReadCursorMode(
	ctx context.Context, name, namespace string,
) (breaker.CursorMode, error) {
	cm, err := c.clientset.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return breaker.CursorModeResume, fmt.Errorf("failed to get config map %s in namespace %s: %w", name, namespace, err)
	}

	if cm.Data == nil {
		return breaker.CursorModeResume, nil
	}

	cursor := cm.Data["cursor"]
	if cursor == "" {
		return breaker.CursorModeResume, nil
	}

	return breaker.CursorMode(cursor), nil
}

func (c *breakerClient) WriteCursorMode(
	ctx context.Context, name, namespace string, mode breaker.CursorMode,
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

		cm.Data["cursor"] = string(mode)

		_, err = cmClient.Update(ctx, cm, metav1.UpdateOptions{})
		if err != nil {
			klog.FromContext(ctx).Error(err, "Error updating circuit breaker config map cursor", "name", name,
				"namespace", namespace)
		}

		return err
	})
}

// breakerStops reports whether the steps that change a quarantine wait (breakerStops of fault-quarantine): the start
// or the growth of a quarantine, and its release. They wait while a circuit breaker is tripped, or when the state of a
// breaker cannot be read, which fails closed. Each breaker is checked, so each records its own trip. A tripped breaker
// gets no requeue: a reset restarts the controller, and its first list of the Incidents queues every node.
func (r *Reconciler) breakerStops(ctx context.Context) (bool, error) {
	var tripped []string

	for _, cb := range r.breakers {
		stop, err := cb.IsTripped(ctx)
		if err != nil {
			return true, fmt.Errorf("check circuit breaker state: %w", err)
		}

		if stop {
			tripped = append(tripped, cb.configMap)
		}
	}

	if len(tripped) == 0 {
		return false, nil
	}

	klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED. The quarantines and the releases wait until the "+
		"breaker is reset: set the status of its ConfigMap to CLOSED, and restart the quarantine controller",
		"configMaps", tripped)

	return true, nil
}

// recordCordonEvent records the quarantine of a node in the window of each breaker
// (recordCordonEventInCircuitBreaker of fault-quarantine). The window counts each node once.
func (r *Reconciler) recordCordonEvent(nodeName string) {
	for _, cb := range r.breakers {
		cb.AddCordonEvent(nodeName)
	}
}
