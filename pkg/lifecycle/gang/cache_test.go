package gang

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// gangPod returns a pod of a gang: the preflight webhook added its label and the gang volume to it.
func gangPod(name, namespace, ip string) *corev1.Pod {
	pod := plainPod(name, namespace, ip)
	pod.Labels = map[string]string{v1alpha1.PreflightLabel: "true"}
	pod.Spec.Volumes = []corev1.Volume{{
		Name: healthcache.GangConfigVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"}},
		},
	}}

	return pod
}

// unlabelledGangPod returns a pod with the gang volume and no label of the webhook: a pod that its author wrote.
func unlabelledGangPod(name, namespace, ip string) *corev1.Pod {
	pod := gangPod(name, namespace, ip)
	pod.Labels = nil

	return pod
}

// plainPod returns a pod that is not in a gang.
func plainPod(name, namespace, ip string) *corev1.Pod {
	return &corev1.Pod{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID(name + "-uid")},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
		Status:     corev1.PodStatus{PodIP: ip, Phase: corev1.PodRunning},
	}
}

// podTransform returns the Pod transform of the cache of the controller-manager, which the preflight controller reads.
func podTransform() toolscache.TransformFunc {
	options := healthcache.OptionsFor(nodecache.NewPruningKeys(), nil, nil)

	for obj, byObject := range options.ByObject {
		if _, ok := obj.(*corev1.Pod); ok {
			return byObject.Transform
		}
	}

	return nil
}

// transformed returns what the Pod transform of the cache keeps of a copy of pod.
func transformed(pod *corev1.Pod) *corev1.Pod {
	GinkgoHelper()

	obj, err := podTransform()(pod.DeepCopy())
	Expect(err).NotTo(HaveOccurred())

	return obj.(*corev1.Pod)
}

var _ = Describe("The preflight controller", func() {
	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCachePreservesPredicateBehavior
	DescribeTable("queues a pass, through the Pod cache of the controller-manager, only for a pod of a gang with the "+
		"label of the webhook: a new pod, and a pod that gets an IP or a new IP",
		func(newPod func(name, namespace, ip string) *corev1.Pod, queued bool) {
			p := gangPodPredicate()
			running := newPod("worker-0", "team-a", "10.0.0.1")

			Expect(p.Create(event.CreateEvent{Object: transformed(newPod("worker-0", "team-a", ""))})).
				To(Equal(queued), "a new pod")
			Expect(p.Update(event.UpdateEvent{ObjectOld: transformed(newPod("worker-0", "team-a", "")),
				ObjectNew: transformed(running)})).To(Equal(queued), "a pod that gets an IP")
			Expect(p.Update(event.UpdateEvent{ObjectOld: transformed(running),
				ObjectNew: transformed(newPod("worker-0", "team-a", "10.0.0.2"))})).To(Equal(queued),
				"a pod that gets a new IP")

			unchangedIP := running.DeepCopy()
			unchangedIP.Spec.Containers = []corev1.Container{{Name: "changed-heavy-field"}}
			Expect(p.Update(event.UpdateEvent{ObjectOld: transformed(running), ObjectNew: transformed(unchangedIP)})).
				To(BeFalse(), "a pod whose IP does not change")
		},
		Entry("a pod of a gang", gangPod, true),
		Entry("a pod with the gang volume and no label of the webhook", unlabelledGangPod, false),
		// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_Reconcile/pod not belonging to gang is skipped
		Entry("a pod that is not in a gang", plainPod, false),
	)
})
