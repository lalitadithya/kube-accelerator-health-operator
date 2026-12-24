package breaker

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// listPageSize is the number of Incidents of each page of the list of a load.
const listPageSize = 500

// Load reads the states of the breakers, creates the absent ConfigMaps, and counts the quarantines of the Incidents.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: setupCircuitBreaker
func Load(ctx context.Context, config Config) error {
	policies := map[string]*policyBreakers{}
	items := config.Policies.Items()

	var errs []error

	for i := range items {
		policy := &items[i]
		if len(policy.Spec.CircuitBreakers) == 0 {
			continue
		}

		policyBreakers, err := loadPolicy(ctx, config.ConfigMaps, policy)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to load the circuit breakers of PipelinePolicy %s: %w", policy.Name, err))

			continue
		}

		policies[policy.Name] = policyBreakers
	}

	if err := errors.Join(errs...); err != nil {
		return err
	}

	if len(policies) > 0 {
		if err := addQuarantines(ctx, config.APIReader, policies); err != nil {
			return fmt.Errorf("failed to count the quarantines of the Incidents: %w", err)
		}
	}

	install(&breakers{
		policies:   policies,
		configMaps: config.ConfigMaps,
		cache:      config.Cache,
	})

	klog.FromContext(ctx).Info("Loaded the circuit breakers", "policies", len(policies))

	return nil
}

// loadPolicy returns the breakers of policy with the states of its ConfigMap, which it creates when it is absent.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: initializeCircuitBreaker
func loadPolicy(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
) (*policyBreakers, error) {
	policyBreakers := &policyBreakers{
		policy:      policy.Name,
		quarantined: sets.New[string](),
	}

	for _, circuitBreaker := range policy.Spec.CircuitBreakers {
		breaker, err := newSlidingWindowBreaker(policy.Name, circuitBreaker)
		if err != nil {
			return nil, fmt.Errorf("failed to create the breaker %s: %w", circuitBreaker.Name, err)
		}

		policyBreakers.breakers = append(policyBreakers.breakers, breaker)
	}

	configMap, err := ensureConfigMap(ctx, configMaps, policy, policyBreakers)
	if err != nil {
		return nil, fmt.Errorf("failed to get or create the ConfigMap: %w", err)
	}

	if err := policyBreakers.read(ctx, configMap); err != nil {
		return nil, fmt.Errorf("failed to read ConfigMap %s: %w", configMap.Name, err)
	}

	return policyBreakers, nil
}

// ensureConfigMap reads the ConfigMap of the policy, or creates it CLOSED when it does not exist, and checks its owner.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.EnsureCircuitBreakerConfigMap
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCircuitBreakerState
func ensureConfigMap(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
	policyBreakers *policyBreakers,
) (*corev1.ConfigMap, error) {
	configMap, err := configMaps.Get(ctx, policy.Name, metav1.GetOptions{})

	switch {
	case apierrors.IsNotFound(err):
		configMap, err = createConfigMap(ctx, configMaps, policy, policyBreakers)
		if err != nil {
			return nil, fmt.Errorf("failed to create ConfigMap %s: %w", policy.Name, err)
		}
	case err != nil:
		return nil, fmt.Errorf("failed to read ConfigMap %s: %w", policy.Name, err)
	}

	if err := checkOwner(configMap, policy); err != nil {
		return nil, err
	}

	return configMap, nil
}

// createConfigMap creates the ConfigMap of the policy with ConfigMapLabel, the policy as owner and each breaker CLOSED.
func createConfigMap(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
	policyBreakers *policyBreakers,
) (*corev1.ConfigMap, error) {
	owner := metav1.NewControllerRef(policy, incidentv1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	owner.BlockOwnerDeletion = ptr.To(false)

	created := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            policy.Name,
			Labels:          map[string]string{ConfigMapLabel: ConfigMapLabelValue},
			OwnerReferences: []metav1.OwnerReference{*owner},
		},
		Data: policyBreakers.data(),
	}

	configMap, err := configMaps.Create(ctx, created, metav1.CreateOptions{FieldManager: fieldManager})
	if apierrors.IsAlreadyExists(err) {
		configMap, err = configMaps.Get(ctx, policy.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("failed to read the ConfigMap that exists: %w", err)
		}

		return configMap, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to send the ConfigMap: %w", err)
	}

	klog.FromContext(ctx).Info("Created the ConfigMap of the circuit breakers",
		"policy", policy.Name,
		"configMap", configMap.Name)

	return configMap, nil
}

// read sets the state of each breaker from configMap. A breaker with no state in it starts CLOSED.
func (p *policyBreakers) read(ctx context.Context, configMap *corev1.ConfigMap) error {
	p.uid = configMap.UID

	for _, breaker := range p.breakers {
		stored := State(configMap.Data[StateKey(breaker.circuitBreaker.Name)])
		knownState := stored == StateClosed || stored == StateTripped

		unknownState := !knownState && stored != ""
		if unknownState {
			return fmt.Errorf("the breaker %s has the unknown state %q", breaker.circuitBreaker.Name, stored)
		}

		if knownState {
			breaker.state = stored
		}

		breaker.storedState = stored
		breaker.recordState()

		klog.FromContext(ctx).Info("Read the state of the circuit breaker",
			"policy", p.policy,
			"breaker", breaker.circuitBreaker.Name,
			"configMap", configMap.Name,
			"state", breaker.state,
			"storedState", stored)
	}

	return nil
}

// addQuarantines lists the Incidents from the API server, one page at a time, and counts each quarantine that holds.
func addQuarantines(ctx context.Context, apiReader client.Reader, policies map[string]*policyBreakers) error {
	list := &incidentv1alpha1.IncidentList{}

	for {
		err := apiReader.List(
			ctx,
			list,
			client.Limit(listPageSize),
			client.Continue(list.Continue),
		)
		if err != nil {
			return fmt.Errorf("failed to list the Incidents: %w", err)
		}

		for i := range list.Items {
			addQuarantine(policies, &list.Items[i])
		}

		if list.Continue == "" {
			return nil
		}
	}
}

// addQuarantine adds the node of incident to the quarantined slots of its policy when its quarantine holds.
func addQuarantine(policies map[string]*policyBreakers, incident *incidentv1alpha1.Incident) {
	quarantine := incident.Status.Quarantine
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)

	holds := quarantine != nil && quarantined
	if !holds {
		return
	}

	policyBreakers := policies[quarantine.Policy]
	if policyBreakers == nil {
		return
	}

	policyBreakers.quarantined.Insert(incidentv1alpha1.NodeName(&incident.Spec))
}
