package breaker

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Load reads the states of the breakers, creates the absent ConfigMaps, and counts the quarantines of the Incidents.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: setupCircuitBreaker
func Load(ctx context.Context, config Config) error {
	rules := map[string]*slidingWindowBreaker{}
	items := config.Policies.Items()

	var errs []error

	for i := range items {
		policy := &items[i]

		for j := range policy.Spec.Rules {
			rule := &policy.Spec.Rules[j]

			breakerEnabled := rule.CircuitBreaker != nil && rule.CircuitBreaker.Enabled
			if !breakerEnabled {
				continue
			}

			breaker, err := loadRule(ctx, config.ConfigMaps, policy, rule)
			if err != nil {
				errs = append(errs, fmt.Errorf(
					"failed to load the circuit breaker of rule %s of PipelinePolicy %s: %w",
					rule.Name,
					policy.Name,
					err,
				))

				continue
			}

			rules[rule.Name] = breaker
		}
	}

	if err := errors.Join(errs...); err != nil {
		return err
	}

	if len(rules) > 0 {
		if err := watchNodes(ctx, config.Cache, rules); err != nil {
			return fmt.Errorf("failed to count the Nodes of the breakers: %w", err)
		}

		if err := addQuarantines(ctx, config.APIReader, rules); err != nil {
			return fmt.Errorf("failed to count the quarantines of the Incidents: %w", err)
		}
	}

	install(&breakers{
		rules:      rules,
		configMaps: config.ConfigMaps,
	})

	klog.FromContext(ctx).Info("Loaded the circuit breakers", "breakers", len(rules))

	return nil
}

// loadRule returns the breaker of rule of policy with the state of its ConfigMap, which it creates when it is absent.
// NVSentinel: fault-quarantine/pkg/initializer/init.go: initializeCircuitBreaker
func loadRule(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
	rule *incidentv1alpha1.PipelineRule,
) (*slidingWindowBreaker, error) {
	breaker, err := newSlidingWindowBreaker(policy.Name, rule)
	if err != nil {
		return nil, fmt.Errorf("failed to create the breaker: %w", err)
	}

	configMap, err := ensureConfigMap(ctx, configMaps, policy, breaker)
	if err != nil {
		return nil, fmt.Errorf("failed to get or create the ConfigMap: %w", err)
	}

	if err := breaker.read(ctx, configMap); err != nil {
		return nil, fmt.Errorf("failed to read ConfigMap %s: %w", configMap.Name, err)
	}

	return breaker, nil
}

// ensureConfigMap reads the ConfigMap of the breaker, or creates it CLOSED when it is absent, and checks its owner.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.EnsureCircuitBreakerConfigMap
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.ReadCircuitBreakerState
func ensureConfigMap(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
	breaker *slidingWindowBreaker,
) (*corev1.ConfigMap, error) {
	name := ConfigMapName(breaker.rule)

	configMap, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("failed to read ConfigMap %s: %w", name, err)
		}

		configMap, err = createConfigMap(ctx, configMaps, policy, breaker)
		if err != nil {
			return nil, fmt.Errorf("failed to create ConfigMap %s: %w", name, err)
		}
	}

	if err := checkOwner(configMap, policy); err != nil {
		return nil, err
	}

	return configMap, nil
}

// createConfigMap creates the ConfigMap of a breaker with CircuitBreakerLabel, its policy as owner, and CLOSED.
func createConfigMap(
	ctx context.Context,
	configMaps typedcorev1.ConfigMapInterface,
	policy *incidentv1alpha1.PipelinePolicy,
	breaker *slidingWindowBreaker,
) (*corev1.ConfigMap, error) {
	owner := metav1.NewControllerRef(policy, incidentv1alpha1.GroupVersion.WithKind("PipelinePolicy"))
	owner.BlockOwnerDeletion = ptr.To(false)

	name := ConfigMapName(breaker.rule)
	created := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Labels:          map[string]string{incidentv1alpha1.CircuitBreakerLabel: incidentv1alpha1.CircuitBreakerLabelValue},
			OwnerReferences: []metav1.OwnerReference{*owner},
		},
		Data: breaker.data(),
	}

	configMap, err := configMaps.Create(ctx, created, metav1.CreateOptions{FieldManager: fieldManager})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			configMap, err = configMaps.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, fmt.Errorf("failed to read the ConfigMap that exists: %w", err)
			}

			return configMap, nil
		}

		return nil, fmt.Errorf("failed to send the ConfigMap: %w", err)
	}

	klog.FromContext(ctx).Info("Created the ConfigMap of the circuit breaker",
		"breaker", breaker.rule,
		"policy", policy.Name,
		"configMap", configMap.Name)

	return configMap, nil
}

// read sets the state of the breaker from configMap. A breaker with no state in it starts CLOSED.
func (b *slidingWindowBreaker) read(ctx context.Context, configMap *corev1.ConfigMap) error {
	b.uid = configMap.UID

	stored := State(configMap.Data[StateKey])
	knownState := stored == StateClosed || stored == StateTripped

	unknownState := !knownState && stored != ""
	if unknownState {
		return fmt.Errorf("the breaker %s has the unknown state %q", b.rule, stored)
	}

	if knownState {
		b.state = stored
	}

	b.storedState = stored
	b.recordState()

	klog.FromContext(ctx).Info("Read the state of the circuit breaker",
		"breaker", b.rule,
		"configMap", configMap.Name,
		"state", b.state,
		"storedState", stored)

	return nil
}

// watchNodes adds the handler that counts the Nodes of each pool to the Node informer, and waits for its first list.
func watchNodes(ctx context.Context, informers ctrlcache.Informers, rules map[string]*slidingWindowBreaker) error {
	informer, err := informers.GetInformer(ctx, &corev1.Node{})
	if err != nil {
		return fmt.Errorf("failed to get the informer of the Nodes: %w", err)
	}

	counter := nodeCounter{ctx: ctx}

	for _, breaker := range rules {
		counter.pools = append(counter.pools, breaker.pool)
	}

	registration, err := informer.AddEventHandler(counter)
	if err != nil {
		return fmt.Errorf("failed to add the handler of the Nodes: %w", err)
	}

	if !toolscache.WaitFor(ctx, "", registration.HasSyncedChecker()) {
		return fmt.Errorf("failed to wait for the first list of the Nodes: %w", context.Cause(ctx))
	}

	return nil
}

// addQuarantines lists the Incidents from the API server, one page at a time, and counts each quarantine that holds.
func addQuarantines(ctx context.Context, apiReader client.Reader, rules map[string]*slidingWindowBreaker) error {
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
			addQuarantine(ctx, rules, &list.Items[i])
		}

		if list.Continue == "" {
			return nil
		}
	}
}

// addQuarantine adds the node of a quarantine that holds to the quarantined slots of the breaker of its stored rule.
func addQuarantine(ctx context.Context, rules map[string]*slidingWindowBreaker, incident *incidentv1alpha1.Incident) {
	quarantine := incident.Status.Quarantine
	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)

	holds := quarantine != nil && quarantined
	if !holds {
		return
	}

	breaker := rules[quarantine.Rule]
	if breaker == nil {
		return
	}

	nodeName := incident.Spec.NodeMeta.Name
	breaker.quarantined.Insert(nodeName)

	klog.FromContext(ctx).V(4).Info("Counted a quarantine that holds in the breaker of its rule",
		"breaker", breaker.rule,
		"node", nodeName)
}
