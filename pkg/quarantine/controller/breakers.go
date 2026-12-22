package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
)

// namedBreaker is a circuit breaker with the name of its ConfigMap, for the logs.
type namedBreaker struct {
	*breaker.SlidingWindowBreaker

	// configMap is the name of the ConfigMap of the breaker.
	configMap string
}

// CircuitBreakers are the circuit breakers of the PipelinePolicies. Only the quarantine stage reads them.
type CircuitBreakers []namedBreaker

// LoadCircuitBreakers creates the circuit breakers of policies, with their ConfigMaps in namespace.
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
				errs = append(errs, fmt.Errorf("failed to create the circuit breaker %s of PipelinePolicy %s: %w",
					cb.Name, policy.Name, err))

				continue
			}

			breakers = append(breakers, nb)
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("failed to load the circuit breakers: %w", err)
	}

	if len(breakers) > 0 {
		klog.FromContext(ctx).Info("Read the circuit breakers of the PipelinePolicies", "circuitBreakers",
			len(breakers))
	}

	return breakers, nil
}

// initializeCircuitBreaker creates the breaker cb of policy, with the window and the bounds of the CRD.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: initializeCircuitBreaker
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.GetCursorMode
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.resetForCreate
func initializeCircuitBreaker(ctx context.Context, policy *v1alpha1.PipelinePolicy, cb v1alpha1.CircuitBreaker,
	k8sClient *breaker.Client, namespace string) (namedBreaker, error) {
	if cb.Match != nil {
		return namedBreaker{}, errors.New("match is not supported yet: a circuit breaker guards every node of the " +
			"cluster")
	}

	owner := metav1.NewControllerRef(policy, v1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	owner.BlockOwnerDeletion = ptr.To(false)

	cfg := breaker.Config{
		Window:                 cb.Window.Duration,
		MaxQuarantinedInWindow: cb.MaxQuarantinedInWindow,
		MaxQuarantined:         cb.MaxQuarantined,
		K8sClient:              k8sClient,
		ConfigMapName:          breaker.ConfigMapName(policy.Name, cb.Name),
		ConfigMapNamespace:     namespace,
		Owner:                  owner,
		Policy:                 policy.Name,
		Breaker:                cb.Name,
	}

	if errs := validation.IsDNS1123Subdomain(cfg.ConfigMapName); len(errs) > 0 {
		return namedBreaker{}, fmt.Errorf("the name of its ConfigMap, %s, is not valid: %s", cfg.ConfigMapName,
			strings.Join(errs, ", "))
	}

	klog.FromContext(ctx).Info("Initializing circuit breaker",
		"configMap", cfg.ConfigMapName,
		"namespace", namespace,
		"maxQuarantinedInWindow", cfg.MaxQuarantinedInWindow,
		"maxQuarantined", cfg.MaxQuarantined,
		"window", cfg.Window)

	b, err := breaker.NewSlidingWindowBreaker(ctx, cfg)
	if err != nil {
		return namedBreaker{}, fmt.Errorf("failed to start the breaker: %w", err)
	}

	mode, err := k8sClient.ReadCursorMode(ctx, cfg.ConfigMapName, namespace)
	if err != nil {
		return namedBreaker{}, fmt.Errorf("failed to read the cursor: %w", err)
	}

	if mode != breaker.CursorModeResume {
		return namedBreaker{}, fmt.Errorf("the cursor %s of the ConfigMap %s is not supported: set it to %s",
			mode, cfg.ConfigMapName, breaker.CursorModeResume)
	}

	return namedBreaker{SlidingWindowBreaker: b, configMap: cfg.ConfigMapName}, nil
}

// breakerStops reports whether a circuit breaker is TRIPPED or fails its check; it checks each breaker.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.breakerStops
func (r *Reconciler) breakerStops(ctx context.Context) (bool, error) {
	stop := false

	for _, cb := range r.breakers {
		tripped, err := cb.IsTripped(ctx)
		if err != nil {
			return true, fmt.Errorf("failed to check the circuit breaker %s: %w", cb.configMap, err)
		}

		if tripped {
			klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED. The new quarantines wait until the breaker is "+
				"reset: set the status of its ConfigMap to CLOSED, and restart the quarantine controller",
				"configMap", cb.configMap)

			stop = true
		}
	}

	return stop, nil
}
