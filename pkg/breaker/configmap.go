package breaker

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// ConfigMapName returns circuit-breaker-<rule>, the name of the ConfigMap of the breaker of rule: at most 79 bytes.
func ConfigMapName(rule string) string {
	return configMapPrefix + rule
}

// data returns the data of the ConfigMap of the breaker: its state.
func (b *slidingWindowBreaker) data() map[string]string {
	return map[string]string{StateKey: string(b.state)}
}

// store writes the state to the ConfigMap of the breaker, when it keeps the state that the package read or wrote.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.WriteCircuitBreakerState
func (b *slidingWindowBreaker) store(ctx context.Context, configMaps typedcorev1.ConfigMapInterface) error {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()

	name := ConfigMapName(b.rule)

	configMap, err := configMaps.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to read ConfigMap %s: %w", name, err)
	}

	if err := b.checkState(configMap); err != nil {
		return err
	}

	configMap.Data = b.data()

	_, err = configMaps.Update(ctx, configMap, metav1.UpdateOptions{FieldManager: fieldManager})
	if err != nil {
		return fmt.Errorf("failed to update ConfigMap %s: %w", name, err)
	}

	b.storedState = b.state

	return nil
}

// checkState fails for another ConfigMap, or for a state that the package did not read or write, such as a reset.
func (b *slidingWindowBreaker) checkState(configMap *corev1.ConfigMap) error {
	if configMap.UID != b.uid {
		return fmt.Errorf("ConfigMap %s has the UID %s, not the UID %s of the load", configMap.Name, configMap.UID, b.uid)
	}

	stored := State(configMap.Data[StateKey])

	knownState := stored == b.storedState || stored == b.state
	if !knownState {
		return fmt.Errorf("the state of breaker %s in ConfigMap %s changed to %q", b.rule, configMap.Name, stored)
	}

	return nil
}

// checkOwner returns an error for a ConfigMap with no CircuitBreakerLabel or no owner policy: not a breaker ConfigMap.
func checkOwner(configMap *corev1.ConfigMap, policy *incidentv1alpha1.PipelinePolicy) error {
	labeled := configMap.Labels[incidentv1alpha1.CircuitBreakerLabel] == incidentv1alpha1.CircuitBreakerLabelValue
	owned := false

	for _, owner := range configMap.OwnerReferences {
		if owner.UID == policy.UID {
			owned = true
		}
	}

	if !labeled || !owned {
		return fmt.Errorf(
			"the ConfigMap %s does not have the label %s=%s and the owner PipelinePolicy %s",
			configMap.Name,
			incidentv1alpha1.CircuitBreakerLabel,
			incidentv1alpha1.CircuitBreakerLabelValue,
			policy.Name,
		)
	}

	return nil
}
