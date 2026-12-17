package controller

// This file connects the circuit breakers of the PipelinePolicies to the quarantine stage. Each breaker keeps its state
// in a ConfigMap. To reset a breaker, an operator sets the status of its ConfigMap to CLOSED, and restarts the
// controller.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// namedBreaker is a circuit breaker with the name of its ConfigMap, for the logs.
type namedBreaker struct {
	*breaker.SlidingWindowBreaker

	configMap string
}

// ConfigMapName returns the name of the ConfigMap that keeps the state of a circuit breaker:
// circuit-breaker-<policy>-<breaker>.
func ConfigMapName(policy, circuitBreaker string) string {
	return "circuit-breaker-" + policy + "-" + circuitBreaker
}

// CircuitBreakers are the circuit breakers of the PipelinePolicies. Only the quarantine stage reads them.
type CircuitBreakers []namedBreaker

// LoadCircuitBreakers creates the circuit breakers of policies, with their ConfigMaps in namespace. The breakers count
// the nodes and the Incidents of cache, and write their state with clientset. It returns an error for each breaker
// that the stage does not support, so the controller does not start.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: setupCircuitBreaker
func LoadCircuitBreakers(ctx context.Context, policies *pipelinepolicy.Policies, cache client.Reader,
	clientset kubernetes.Interface, namespace string) (CircuitBreakers, error) {
	var (
		breakers  CircuitBreakers
		errs      []error
		k8sClient = breaker.NewClient(cache, clientset)
		items     = policies.Items()
	)

	for i := range items {
		policy := &items[i]

		for _, cb := range policy.Spec.CircuitBreakers {
			nb, err := initializeCircuitBreaker(ctx, policy, cb, k8sClient, namespace)
			if err != nil {
				errs = append(errs, fmt.Errorf("PipelinePolicy %s, circuit breaker %s: %w", policy.Name, cb.Name, err))

				continue
			}

			breakers = append(breakers, nb)
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to initialize all circuit breakers: %w", err)
	}

	if len(breakers) > 0 {
		klog.FromContext(ctx).Info("Read the circuit breakers of the PipelinePolicies", "circuitBreakers",
			len(breakers))
	}

	return breakers, nil
}

// initializeCircuitBreaker creates one circuit breaker. maxQuarantinedInWindow gives the bound percentage or maxNodes
// of fault-quarantine, and maxQuarantined gives maxCordonedPercentage or maxCordonedNodes. The stage does not support
// match, or the cursor CREATE.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: initializeCircuitBreaker
func initializeCircuitBreaker(ctx context.Context, policy *v1alpha1.PipelinePolicy, cb v1alpha1.CircuitBreaker,
	k8sClient *breaker.Client, namespace string) (namedBreaker, error) {
	if cb.Match != nil {
		return namedBreaker{}, errors.New("match is not supported yet: a circuit breaker guards every node of the " +
			"cluster")
	}

	// The policy controls the ConfigMap of the breaker. The reference does not block the deletion of the policy, so
	// the controller needs no permission to update the finalizers of the policy.
	owner := metav1.NewControllerRef(policy, v1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	owner.BlockOwnerDeletion = ptr.To(false)

	cfg := breaker.Config{
		Window:             defaultWindow,
		K8sClient:          k8sClient,
		ConfigMapName:      ConfigMapName(policy.Name, cb.Name),
		ConfigMapNamespace: namespace,
		Owner:              owner,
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

	// After a reset, the cursor CREATE makes fault-quarantine read the events again. The Incidents keep no events, so
	// the stage supports only RESUME.
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.resetForCreate
	mode, err := b.GetCursorMode(ctx)
	if err != nil {
		return namedBreaker{}, fmt.Errorf("failed to read cursor mode: %w", err)
	}

	if mode != breaker.CursorModeResume {
		return namedBreaker{}, fmt.Errorf("the cursor %s of the ConfigMap %s is not supported: set it to %s",
			mode, cfg.ConfigMapName, breaker.CursorModeResume)
	}

	return namedBreaker{SlidingWindowBreaker: b, configMap: cfg.ConfigMapName}, nil
}

// defaultWindow is the window of a breaker with no window: the default of the CRD, and of fault-quarantine.
const defaultWindow = 5 * time.Minute

// limit returns a limit of a breaker as a percentage or as a number of nodes. An unset limit gives zero for both.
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

// breakerStops reports whether the steps that change a quarantine must wait: the start, the growth and the release.
// They wait while a circuit breaker is TRIPPED, and when the check of a breaker fails. The repair and the release of a
// deleted Incident do not wait. The method checks each breaker, so each breaker records its own trip. A tripped
// breaker gets no requeue: after a reset, the controller restarts and queues each Incident.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.breakerStops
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
