//go:build e2e

package quarantine

import (
	"context"
	"fmt"
	"math/rand/v2"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// breakerName is the name of the circuit breaker of each policy with a breaker.
const breakerName = "nodes"

// withBreaker gives the policy the name and the circuit breaker cb with the name breakerName.
func withBreaker(policy *v1alpha1.PipelinePolicy, name string, cb v1alpha1.CircuitBreaker,
) *v1alpha1.PipelinePolicy {
	cb.Name = breakerName
	policy.Name = name
	policy.Spec.CircuitBreakers = []v1alpha1.CircuitBreaker{cb}

	return policy
}

// useBreakerState writes the state to the ConfigMap of a breaker before the controller reads it, as NVSentinel does
// with its option CircuitBreakerState. DeferCleanup deletes the ConfigMap after the container.
func useBreakerState(ctx context.Context, configMap string, state breaker.State) {
	GinkgoHelper()

	Expect(setBreakerState(ctx, configMap, state)).To(Succeed())

	DeferCleanup(func(ctx context.Context) {
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: framework.Namespace, Name: configMap}}
		Expect(client.IgnoreNotFound(f.Client.Delete(ctx, cm))).To(Succeed())
	})
}

// setBreakerState writes the state and the cursor RESUME to the ConfigMap of a breaker, and creates the ConfigMap when
// it does not exist. With the state CLOSED and a restart of the controller, this is the reset of the breaker. It ports
// SetCircuitBreakerState of NVSentinel without the restart. The stage supports only the cursor RESUME.
func setBreakerState(ctx context.Context, configMap string, state breaker.State) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm := &corev1.ConfigMap{}

		err := f.Client.Get(ctx, types.NamespacedName{Namespace: framework.Namespace, Name: configMap}, cm)
		if apierrors.IsNotFound(err) {
			cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: framework.Namespace, Name: configMap}}
			cm.Data = map[string]string{"status": string(state), "cursor": string(breaker.CursorModeResume)}

			return f.Client.Create(ctx, cm)
		}

		if err != nil {
			return err
		}

		if cm.Data == nil {
			cm.Data = map[string]string{}
		}

		cm.Data["status"] = string(state)
		cm.Data["cursor"] = string(breaker.CursorModeResume)

		return f.Client.Update(ctx, cm)
	})
}

// breakerState returns the state in the ConfigMap of a breaker, as GetCircuitBreakerState of NVSentinel.
func breakerState(ctx context.Context, configMap string) (string, error) {
	cm := &corev1.ConfigMap{}
	if err := f.Client.Get(ctx, types.NamespacedName{Namespace: framework.Namespace, Name: configMap}, cm); err != nil {
		return "", err
	}

	return cm.Data["status"], nil
}

// expectQuarantined checks that the quarantine of basicMatchPolicy holds the node: the condition Quarantined is True,
// and the node has the cordon and the taint of the rule.
func expectQuarantined(ctx context.Context, g Gomega, node string) {
	incident, err := f.GetIncident(ctx, node)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeTrue(), "no quarantine holds the node %s",
		node)

	n, err := f.GetNode(ctx, node)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(n.Spec.Unschedulable).To(BeTrue(), "the node %s has no cordon", node)
	g.Expect(n.Spec.Taints).To(ContainElement(And(HaveField("Key", basicMatchTaint.Key),
		HaveField("Value", basicMatchTaint.Value), HaveField("Effect", basicMatchTaint.Effect))))
}

// waitForPause waits until the end of the failures pauses the quarantine of the node. The policies of the suite have
// only quarantine sections, so the pipeline stops at the drain: no release comes, and the quarantine holds the node.
func waitForPause(ctx context.Context, node string) {
	GinkgoHelper()

	f.WaitForCondition(ctx, node, v1alpha1.ConditionQuarantined, metav1.ConditionFalse, v1alpha1.ReasonPaused)

	incident, err := f.GetIncident(ctx, node)
	Expect(err).NotTo(HaveOccurred())
	Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeTrue(), "no quarantine holds the node %s", node)
}

// liftAfterPause waits until the end of the failures pauses the quarantine of the node (see waitForPause). Then it
// deletes the Incident, which lifts the quarantine as a release does, and waits until the Incident is gone.
func liftAfterPause(ctx context.Context, node string) {
	GinkgoHelper()

	waitForPause(ctx, node)
	Expect(f.DeleteAndWait(ctx, &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node}})).To(Succeed())
}

// expectNotQuarantined checks that no quarantine holds the node, and that the node has no cordon and no taint of
// basicMatchPolicy. It ports AssertNodeNeverQuarantined of NVSentinel for one check.
func expectNotQuarantined(ctx context.Context, g Gomega, node string) {
	incident, err := f.GetIncident(ctx, node)
	if !apierrors.IsNotFound(err) {
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeFalse(), "a quarantine holds the node %s",
			node)
	}

	n, err := f.GetNode(ctx, node)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(n.Spec.Unschedulable).To(BeFalse(), "the node %s has a cordon", node)
	g.Expect(n.Spec.Taints).NotTo(ContainElement(HaveField("Key", basicMatchTaint.Key)))
}

// randomString returns a random string of the given length, as generateRandomString of NVSentinel.
func randomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ._-"

	b := make([]byte, length)
	for i := range b {
		b[i] = charset[rand.IntN(len(charset))]
	}

	return string(b)
}

// cordoned returns the nodes that have a cordon.
func cordoned(ctx context.Context, nodes []string) ([]string, error) {
	var found []string

	for _, name := range nodes {
		node, err := f.GetNode(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("read the node %s: %w", name, err)
		}

		if node.Spec.Unschedulable {
			found = append(found, name)
		}
	}

	return found, nil
}
