package informers

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// The specs read the counters before and after their actions: the specs of the suite share the counters.
var _ = Describe("The metrics of the actions on the pods", func() {
	It("count the evictions by result, and the forced deletions by namespace", func(ctx SpecContext) {
		informers := NewInformers(env.Client, env.Clientset, nil)
		namespace := createNamespace(ctx)
		pods := env.Clientset.CoreV1().Pods(namespace)

		// runningPod creates a pod with the phase Running. The eviction of a pending pod ignores the budgets.
		runningPod := func(name string) *corev1.Pod {
			pod, err := pods.Create(ctx, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{"app": name}},
				Spec: corev1.PodSpec{NodeName: uniqueName("node"),
					Containers: []corev1.Container{{Name: "workload", Image: "busybox"}}},
			}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(forceDelete, namespace, name)

			pod.Status.Phase = corev1.PodRunning
			pod, err = pods.UpdateStatus(ctx, pod, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			return pod
		}

		// envtest runs no disruption controller. So the budget has no status, and it refuses each eviction.
		minAvailable := intstr.FromInt32(1)
		_, err := env.Clientset.PolicyV1().PodDisruptionBudgets(namespace).Create(ctx, &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{Name: "blocked", Namespace: namespace},
			Spec: policyv1.PodDisruptionBudgetSpec{MinAvailable: &minAvailable,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "blocked"}}},
		}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		evicted, blocked, notFound := evictions.WithLabelValues(evictionEvicted),
			evictions.WithLabelValues(evictionPDBBlocked), evictions.WithLabelValues(evictionNotFound)
		before := []float64{testutil.ToFloat64(evicted), testutil.ToFloat64(blocked), testutil.ToFloat64(notFound)}

		Expect(informers.sendEvictionRequestForPod(ctx, namespace, runningPod("free"))).To(Succeed())
		Expect(informers.sendEvictionRequestForPod(ctx, namespace, runningPod("blocked"))).NotTo(Succeed())
		Expect(informers.sendEvictionRequestForPod(ctx, namespace, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "missing", Namespace: namespace}})).To(Succeed())
		Expect(informers.forceDeletePods(ctx, []*corev1.Pod{runningPod("forced")})).To(Succeed())

		Expect([]float64{testutil.ToFloat64(evicted), testutil.ToFloat64(blocked), testutil.ToFloat64(notFound)}).
			To(Equal([]float64{before[0] + 1, before[1] + 1, before[2] + 1}))
		Expect(testutil.ToFloat64(forceDeletions.WithLabelValues(namespace))).To(Equal(1.0))
	})
})
