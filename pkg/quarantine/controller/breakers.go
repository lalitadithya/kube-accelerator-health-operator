package controller

// This file connects the circuit breakers of the QuarantinePolicies to the quarantine stage: setupCircuitBreaker and
// initializeCircuitBreaker of the initializer of fault-quarantine, and breakerStops and
// recordCordonEventInCircuitBreaker of its reconciler. Each breaker keeps its state in a ConfigMap, as the breaker of
// fault-quarantine does, and an operator resets it the same way: set the status of the ConfigMap to CLOSED, and
// restart the controller.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// namedBreaker is a circuit breaker with the name of its ConfigMap, for the logs.
type namedBreaker struct {
	*breaker.SlidingWindowBreaker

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
func loadCircuitBreakers(ctx context.Context, policies []v1alpha1.QuarantinePolicy, k8sClient *breaker.Client,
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
	k8sClient *breaker.Client, namespace string) (namedBreaker, error) {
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

	return namedBreaker{SlidingWindowBreaker: b, configMap: cfg.ConfigMapName}, nil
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
