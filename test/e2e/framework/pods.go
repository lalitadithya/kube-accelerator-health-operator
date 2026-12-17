package framework

import (
	"context"
	"fmt"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PauseImage is the image of the pods of the tests. The kind nodes have it, because it is the sandbox image of
// containerd. It stops at once on SIGTERM.
const PauseImage = "registry.k8s.io/pause:3.10"

// PodOptions change the pods of [Framework.CreatePods].
type PodOptions struct {
	// Labels are the labels of each pod.
	Labels map[string]string

	// Finalizers are the finalizers of each pod. After its deletion, a pod with a finalizer stays `Terminating`, as
	// the pod of busybox-pod-with-finalizer.yaml of NVSentinel.
	Finalizers []string

	// Annotations are the annotations of each pod.
	Annotations map[string]string

	// Mutate changes each pod before its creation.
	Mutate func(*corev1.Pod)
}

// CreateNamespace creates a namespace with the labels, and returns its name: the prefix, a dash, and 5 random
// characters. A policy selects it with the pattern `<prefix>-*`. The random name keeps a namespace of an earlier run,
// which can still terminate, out of the way. DeferCleanup deletes the namespace after the spec, or after the container
// of an Ordered container.
// NVSentinel: tests/helpers/kube.go: CreateNamespace
func (f *Framework) CreateNamespace(ctx context.Context, prefix string, labels map[string]string) string {
	ginkgo.GinkgoHelper()

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: prefix + "-", Labels: labels}}
	gomega.Expect(f.Client.Create(ctx, namespace)).To(gomega.Succeed())

	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(f.DeleteNamespace(ctx, namespace.Name)).To(gomega.Succeed())
	})

	return namespace.Name
}

// DeleteNamespace removes the finalizers of the pods of the namespace, deletes the namespace, and waits until it is
// gone.
// NVSentinel: tests/helpers/kube.go: DeleteNamespace
func (f *Framework) DeleteNamespace(ctx context.Context, name string) error {
	pods := &corev1.PodList{}
	if err := f.Client.List(ctx, pods, client.InNamespace(name)); err != nil {
		return fmt.Errorf("list the pods of the namespace %s: %w", name, err)
	}

	for i := range pods.Items {
		if len(pods.Items[i].Finalizers) > 0 {
			if err := f.RemovePodFinalizers(ctx, name, pods.Items[i].Name); err != nil {
				return err
			}
		}
	}

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, namespace)); err != nil {
		return fmt.Errorf("delete the namespace %s: %w", name, err)
	}

	return f.WaitForGone(ctx, namespace)
}

// CreatePods creates count pods on the node, in the namespace, and returns their names. The pods run [PauseImage],
// and tolerate each taint: a pod of a test stays on its node after a quarantine, until the drain evicts it. As the
// pods of busybox-pods.yaml of NVSentinel, they bind to the node with spec.nodeName, without the scheduler.
// NVSentinel: tests/helpers/node_drainer.go: CreatePodsFromTemplate
func (f *Framework) CreatePods(ctx context.Context, namespace, node string, count int, opts PodOptions) []string {
	ginkgo.GinkgoHelper()

	names := make([]string, 0, count)

	for range count {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "e2e-",
				Namespace:    namespace,
				Labels:       opts.Labels,
				Annotations:  opts.Annotations,
				Finalizers:   opts.Finalizers,
			},
			Spec: corev1.PodSpec{
				NodeName:                      node,
				TerminationGracePeriodSeconds: ptr.To[int64](1),
				Tolerations:                   []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
				Containers: []corev1.Container{{
					Name:  "pause",
					Image: PauseImage,
				}},
			},
		}

		if opts.Mutate != nil {
			opts.Mutate(pod)
		}

		gomega.Expect(f.Client.Create(ctx, pod)).To(gomega.Succeed())
		names = append(names, pod.Name)
	}

	return names
}

// WaitForPodsRunning waits until each pod is Running.
// NVSentinel: tests/helpers/kube.go: WaitForPodsRunning
func (f *Framework) WaitForPodsRunning(ctx context.Context, namespace string, names []string) {
	ginkgo.GinkgoHelper()

	for _, name := range names {
		gomega.Eventually(ctx, func() (corev1.PodPhase, error) {
			pod, err := f.GetPod(ctx, namespace, name)
			if err != nil {
				return "", err
			}

			return pod.Status.Phase, nil
		}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.Equal(corev1.PodRunning),
			"the pod %s/%s is not Running", namespace, name)
	}
}

// WaitForPodsDeleted waits until each pod is gone.
// NVSentinel: tests/helpers/kube.go: WaitForPodsDeleted
func (f *Framework) WaitForPodsDeleted(ctx context.Context, namespace string, names []string) {
	ginkgo.GinkgoHelper()

	for _, name := range names {
		gomega.Eventually(ctx, func() bool {
			_, err := f.GetPod(ctx, namespace, name)
			return apierrors.IsNotFound(err)
		}).WithTimeout(Timeout).WithPolling(Interval).Should(gomega.BeTrue(), "the pod %s/%s is not gone",
			namespace, name)
	}
}

// ConsistentlyPodsExist checks for [NeverTimeout] that no pod is deleted.
// NVSentinel: tests/helpers/kube.go: AssertPodsNeverDeleted
func (f *Framework) ConsistentlyPodsExist(ctx context.Context, namespace string, names []string) {
	ginkgo.GinkgoHelper()

	gomega.Consistently(ctx, func() error {
		for _, name := range names {
			pod, err := f.GetPod(ctx, namespace, name)
			if err != nil {
				return err
			}

			if pod.DeletionTimestamp != nil {
				return fmt.Errorf("the pod %s/%s has a deletion timestamp", namespace, name)
			}
		}

		return nil
	}).WithTimeout(NeverTimeout).WithPolling(Interval).Should(gomega.Succeed())
}

// GetPod reads the pod.
func (f *Framework) GetPod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	pod := &corev1.Pod{}
	if err := f.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, pod); err != nil {
		return nil, err
	}

	return pod, nil
}

// DeletePods deletes the pods, as a workload that ends. It does not wait.
// NVSentinel: tests/helpers/kube.go: DeletePodsByNames
func (f *Framework) DeletePods(ctx context.Context, namespace string, names []string) error {
	for _, name := range names {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
		if err := client.IgnoreNotFound(f.Client.Delete(ctx, pod)); err != nil {
			return fmt.Errorf("delete the pod %s/%s: %w", namespace, name, err)
		}
	}

	return nil
}

// RemovePodFinalizers removes the finalizers of the pod, so that a deleted pod can go.
func (f *Framework) RemovePodFinalizers(ctx context.Context, namespace, name string) error {
	patch := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`))

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
	if err := client.IgnoreNotFound(f.Client.Patch(ctx, pod, patch)); err != nil {
		return fmt.Errorf("remove the finalizers of the pod %s/%s: %w", namespace, name, err)
	}

	return nil
}
