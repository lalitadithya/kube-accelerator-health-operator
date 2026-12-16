package informers

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("The actions on a pod", func() {
	// The specs read the pods from the API server: with no cache, each read sees the last write.
	var informers *Informers

	BeforeEach(func() {
		informers = NewInformers(env.Client, env.Clientset, nil)
	})

	// act runs the eviction or the forced deletion of observed.
	act := func(ctx SpecContext, operation, namespace string, observed *corev1.Pod) error {
		if operation == "evict" {
			return informers.sendEvictionRequestForPod(ctx, namespace, observed)
		}

		return informers.forceDeletePods(ctx, []*corev1.Pod{observed})
	}

	DescribeTable("are refused for a stale observation of the pod",
		func(ctx SpecContext, operation string) {
			namespace := createNamespace(ctx)
			pods := env.Clientset.CoreV1().Pods(namespace)
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: operation, Namespace: namespace,
					Labels: map[string]string{"mode": "immediate"}},
				Spec: corev1.PodSpec{NodeName: uniqueName("node"),
					Containers: []corev1.Container{{Name: "workload", Image: "busybox"}}},
			}

			observed, err := pods.Create(ctx, pod, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(forceDelete, namespace, pod.Name)

			updated := observed.DeepCopy()
			updated.Labels["mode"] = "completion"
			_, err = pods.Update(ctx, updated, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			err = act(ctx, operation, namespace, observed)
			Expect(apierrors.IsConflict(err)).To(BeTrue(), "stale labels must cause an API conflict, got %v", err)

			current, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(current.DeletionTimestamp).To(BeNil())
			Expect(current.Labels).To(HaveKeyWithValue("mode", "completion"))

			forceDelete(ctx, namespace, pod.Name)
			Eventually(func() bool {
				_, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})

				return apierrors.IsNotFound(err)
			}).WithContext(ctx).Should(BeTrue())

			replacement, err := pods.Create(ctx, pod, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(replacement.UID).NotTo(Equal(observed.UID))

			err = act(ctx, operation, namespace, observed)
			Expect(apierrors.IsConflict(err)).To(BeTrue(),
				"an observation of the previous pod must not act on its replacement, got %v", err)

			current, err = pods.Get(ctx, pod.Name, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(current.UID).To(Equal(replacement.UID))
			Expect(current.DeletionTimestamp).To(BeNil())
		},
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestSendEvictionRequestForPodAndForceDeletePods_StaleObservation_RejectsActions/evict
		Entry("an eviction", "evict"),
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestSendEvictionRequestForPodAndForceDeletePods_StaleObservation_RejectsActions/delete
		Entry("a forced deletion", "delete"),
	)

	DescribeTable("past the termination deadline, do not force-delete a pod that changed after the observation",
		func(ctx SpecContext, mode string) {
			namespace := createNamespace(ctx)
			nodeName := uniqueName("node")
			pods := env.Clientset.CoreV1().Pods(namespace)
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: mode, Namespace: namespace,
					Labels: map[string]string{"mode": "immediate"}},
				Spec: corev1.PodSpec{NodeName: nodeName, TerminationGracePeriodSeconds: new(int64(1)),
					Containers: []corev1.Container{{Name: "worker", Image: "busybox"}}},
			}

			created, err := pods.Create(ctx, pod, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(forceDelete, namespace, pod.Name)

			created.Status.Phase = corev1.PodRunning
			_, err = pods.UpdateStatus(ctx, created, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			// The deletion of a pod in the phase Running waits for its grace period, as an eviction does.
			Expect(pods.Delete(ctx, mode, metav1.DeleteOptions{GracePeriodSeconds: new(int64(1))})).To(Succeed())

			observed, err := pods.Get(ctx, mode, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(observed.DeletionTimestamp).NotTo(BeNil())

			updated := observed.DeepCopy()
			updated.Labels["mode"] = mode
			updated, err = pods.Update(ctx, updated, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())
			Expect(updated.ResourceVersion).NotTo(Equal(observed.ResourceVersion))

			// The deadline is the deletion timestamp, the grace period, and the timeout of the check.
			deadline := observed.DeletionTimestamp.Add(2 * time.Second)
			Eventually(func() bool { return time.Now().After(deadline) }).
				WithTimeout(5 * time.Second).WithPolling(20 * time.Millisecond).Should(BeTrue())

			filter := func(p *corev1.Pod) bool { return p.Labels["mode"] == "immediate" }
			Expect(informers.CheckIfObservedPodsAreEvictedInImmediateMode(ctx, []string{namespace}, nodeName,
				time.Second, []*corev1.Pod{observed}, nil, filter)).To(BeFalse())

			current, err := pods.Get(ctx, mode, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred(), "the stale observation must not force-delete the relabelled pod")
			Expect(current.ResourceVersion).To(Equal(updated.ResourceVersion))
			Expect(current.Labels).To(HaveKeyWithValue("mode", mode))
			Expect(current.UID).To(Equal(observed.UID))
			Expect(current.DeletionTimestamp).To(Equal(observed.DeletionTimestamp))
		},
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestCheckIfObservedPodsAreEvictedInImmediateMode_RelabelledPods_RejectsStaleDeletion/completion
		Entry("a pod relabelled into another mode", "completion"),
		// NVSentinel: node-drainer/pkg/informers/pod_policies_test.go: TestCheckIfObservedPodsAreEvictedInImmediateMode_RelabelledPods_RejectsStaleDeletion/unmatched
		Entry("a pod relabelled out of every pod policy", "unmatched"),
	)
})
