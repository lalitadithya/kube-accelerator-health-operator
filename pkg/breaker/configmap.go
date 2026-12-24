package breaker

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fieldManager is the field manager of the writes of the ConfigMaps.
const fieldManager = "circuit-breaker"

// storeTimeout is the longest time of the read and the write of a ConfigMap under the write lock.
const storeTimeout = 10 * time.Second

// data returns the data of the ConfigMap of the policy: the state of each breaker.
func (p *policyBreakers) data() map[string]string {
	data := map[string]string{}

	for _, breaker := range p.breakers {
		data[StateKey(breaker.circuitBreaker.Name)] = string(breaker.state)
	}

	return data
}

// store writes the states to the ConfigMap of the policy, when it keeps the states that the package read or wrote.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: FaultQuarantineClient.WriteCircuitBreakerState
func (p *policyBreakers) store(ctx context.Context, configMaps typedcorev1.ConfigMapInterface) error {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()

	configMap, err := configMaps.Get(ctx, p.policy, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to read ConfigMap %s: %w", p.policy, err)
	}

	if err := p.checkStates(configMap); err != nil {
		return err
	}

	configMap.Data = p.data()

	_, err = configMaps.Update(ctx, configMap, metav1.UpdateOptions{FieldManager: fieldManager})
	if err != nil {
		return fmt.Errorf("failed to update ConfigMap %s: %w", p.policy, err)
	}

	for _, breaker := range p.breakers {
		breaker.storedState = breaker.state
	}

	return nil
}

// checkStates fails for another ConfigMap, or for a state that the package did not read or write, such as a reset.
func (p *policyBreakers) checkStates(configMap *corev1.ConfigMap) error {
	if configMap.UID != p.uid {
		return fmt.Errorf("ConfigMap %s has the UID %s, not the UID %s of the load", p.policy, configMap.UID, p.uid)
	}

	for _, breaker := range p.breakers {
		stored := State(configMap.Data[StateKey(breaker.circuitBreaker.Name)])

		knownState := stored == breaker.storedState || stored == breaker.state
		if !knownState {
			return fmt.Errorf(
				"the state of breaker %s in ConfigMap %s changed to %q",
				breaker.circuitBreaker.Name,
				p.policy,
				stored,
			)
		}
	}

	return nil
}

// checkOwner returns an error for a ConfigMap with no ConfigMapLabel or no owner policy: it is not a breaker ConfigMap.
func checkOwner(configMap *corev1.ConfigMap, policy *incidentv1alpha1.PipelinePolicy) error {
	labeled := configMap.Labels[ConfigMapLabel] == ConfigMapLabelValue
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
			ConfigMapLabel,
			ConfigMapLabelValue,
			policy.Name,
		)
	}

	return nil
}
