//go:build e2e

package quarantine

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// breakerRule is the rule of basicMatchPolicy, whose circuit breaker the specs read and reset.
const breakerRule = "basic-match-rule"

// withBreaker gives the policy the name, and its rule breakerRule the circuit breaker.
func withBreaker(
	policy *incidentv1alpha1.PipelinePolicy,
	name string,
	circuitBreaker incidentv1alpha1.CircuitBreaker,
) *incidentv1alpha1.PipelinePolicy {
	circuitBreaker.Enabled = true
	policy.Name = name

	for i := range policy.Spec.Rules {
		if policy.Spec.Rules[i].Name == breakerRule {
			policy.Spec.Rules[i].CircuitBreaker = &circuitBreaker
		}
	}

	return policy
}

// setBreakerState writes the state of the breaker to the ConfigMap of its policy, as an operator does at a reset.
func setBreakerState(ctx context.Context, configMapName string, state breaker.State) error {
	key := types.NamespacedName{Namespace: framework.Namespace, Name: configMapName}

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		configMap := &corev1.ConfigMap{}
		if err := f.Client.Get(ctx, key, configMap); err != nil {
			return fmt.Errorf("failed to read the ConfigMap: %w", err)
		}

		configMap.Data[breaker.StateKey(breakerRule)] = string(state)

		if err := f.Client.Update(ctx, configMap); err != nil {
			return fmt.Errorf("failed to update the ConfigMap: %w", err)
		}

		return nil
	})
	if err != nil {
		return fmt.Errorf("failed to write the state %s to the ConfigMap %s: %w", state, configMapName, err)
	}

	return nil
}

// breakerState returns the state of the breaker in the ConfigMap of its policy.
// NVSentinel: tests/helpers/fault_quarantine.go: GetCircuitBreakerState
func breakerState(ctx context.Context, configMapName string) (string, error) {
	configMap := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: framework.Namespace, Name: configMapName}

	if err := f.Client.Get(ctx, key, configMap); err != nil {
		return "", fmt.Errorf("failed to read the ConfigMap %s: %w", configMapName, err)
	}

	return configMap.Data[breaker.StateKey(breakerRule)], nil
}

// expectQuarantined checks that the quarantine of basicMatchPolicy holds the node, with its cordon and its taint.
func expectQuarantined(ctx context.Context, g Gomega, nodeName string) {
	incident, err := f.GetIncident(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())

	quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
	g.Expect(quarantined).To(BeTrue(), "no quarantine holds the node %s", nodeName)

	node, err := f.GetNode(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(node.Spec.Unschedulable).To(BeTrue(), "the node %s has no cordon", nodeName)
	g.Expect(node.Spec.Taints).To(ContainElement(And(
		HaveField("Key", basicMatchTaint.Key),
		HaveField("Value", basicMatchTaint.Value),
		HaveField("Effect", basicMatchTaint.Effect),
	)))
}

// waitForRelease waits until the end of the failures lifts the quarantine of the node, and the Incident goes.
func waitForRelease(ctx context.Context, nodeName string) {
	GinkgoHelper()

	Expect(f.WaitForGone(ctx, &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})).To(Succeed())
	expectNotQuarantined(ctx, Default, nodeName)
}

// expectNotQuarantined checks that no quarantine holds the node, and that it has no cordon and no basicMatchTaint.
func expectNotQuarantined(ctx context.Context, g Gomega, nodeName string) {
	incident, err := f.GetIncident(ctx, nodeName)
	if !apierrors.IsNotFound(err) {
		g.Expect(err).NotTo(HaveOccurred())

		quarantined := meta.IsStatusConditionTrue(incident.Status.Conditions, incidentv1alpha1.ConditionQuarantined)
		g.Expect(quarantined).To(BeFalse(), "a quarantine holds the node %s", nodeName)
	}

	node, err := f.GetNode(ctx, nodeName)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(node.Spec.Unschedulable).To(BeFalse(), "the node %s has a cordon", nodeName)
	g.Expect(node.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
}

// cordonedNodeNames returns the names of the nodes that have a cordon.
func cordonedNodeNames(ctx context.Context, nodeNames []string) ([]string, error) {
	var cordonedNames []string

	for _, nodeName := range nodeNames {
		node, err := f.GetNode(ctx, nodeName)
		if err != nil {
			return nil, fmt.Errorf("failed to check the cordon of the node %s: %w", nodeName, err)
		}

		if node.Spec.Unschedulable {
			cordonedNames = append(cordonedNames, nodeName)
		}
	}

	return cordonedNames, nil
}
