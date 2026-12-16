package gang

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

// gangPod returns a pod of a gang: the preflight webhook added the gang volume to it.
func gangPod(name, namespace, ip string) *corev1.Pod {
	pod := plainPod(name, namespace, ip)
	pod.Spec.Volumes = []corev1.Volume{{
		Name: GangConfigVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"}},
		},
	}}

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

// transformed returns what TransformPod keeps of a copy of pod.
func transformed(pod *corev1.Pod) *corev1.Pod {
	GinkgoHelper()

	obj, err := TransformPod()(pod.DeepCopy())
	Expect(err).NotTo(HaveOccurred())

	return obj.(*corev1.Pod)
}

var _ = Describe("The Pod cache of the gang controller", func() {
	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCacheRetainsRequiredFields
	It("keeps only the fields that the gang controller reads of a gang pod", func() {
		deletionTime := metav1.NewTime(time.Now())
		podGroup := "training"
		original := &corev1.Pod{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{
				Name:              "worker-0",
				Namespace:         "team-a",
				UID:               "pod-uid",
				ResourceVersion:   "42",
				DeletionTimestamp: &deletionTime,
				Annotations:       map[string]string{"scheduler.example/group": "training"},
				Labels:            map[string]string{"job": "training"},
				Finalizers:        []string{"unused"},
				ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "unused"}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-a",
				Volumes: []corev1.Volume{
					{
						Name: GangConfigVolumeName,
						VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"},
							Optional:             ptr.To(true),
						}},
					},
					{Name: "unused"},
				},
				SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: &podGroup},
				Containers:      []corev1.Container{{Name: "large", Image: "large-image"}},
				InitContainers:  []corev1.Container{{Name: "large-init", Image: "large-image"}},
			},
			Status: corev1.PodStatus{
				PodIP:      "10.0.0.1",
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady}},
			},
		}

		got, err := TransformPod()(original)
		Expect(err).NotTo(HaveOccurred())

		Expect(got).To(BeIdenticalTo(original))
		Expect(got).To(Equal(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "worker-0",
				Namespace:         "team-a",
				UID:               "pod-uid",
				ResourceVersion:   "42",
				DeletionTimestamp: &deletionTime,
				Annotations:       map[string]string{"scheduler.example/group": "training"},
				Labels:            map[string]string{"job": "training"},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-a",
				Volumes: []corev1.Volume{{
					Name: GangConfigVolumeName,
					VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"},
					}},
				}},
				SchedulingGroup: &corev1.PodSchedulingGroup{PodGroupName: &podGroup},
			},
			Status: corev1.PodStatus{
				PodIP: "10.0.0.1",
				Phase: corev1.PodRunning,
			},
		}))
	})

	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCachePreservesPredicateBehavior
	It("keeps what the predicate of the gang controller reads", func() {
		oldPod := gangPod("worker-0", "team-a", "")
		newPod := gangPod("worker-0", "team-a", "10.0.0.1")

		p := podIPChangedPredicate()
		Expect(p.Create(event.CreateEvent{Object: transformed(newPod)})).To(BeTrue())
		Expect(p.Update(event.UpdateEvent{ObjectOld: transformed(oldPod), ObjectNew: transformed(newPod)})).
			To(BeTrue())

		unchangedIP := newPod.DeepCopy()
		unchangedIP.Spec.Containers = []corev1.Container{{Name: "changed-heavy-field"}}
		Expect(p.Update(event.UpdateEvent{ObjectOld: transformed(newPod), ObjectNew: transformed(unchangedIP)})).
			To(BeFalse())
	})

	// NVSentinel: preflight/pkg/controller/gang_controller_test.go: TestGangController_Reconcile/pod not belonging to gang is skipped
	// The gang controller skips a pod that is not in a gang before a pass: its predicate does not queue it.
	It("does not queue a pod that is not in a gang", func() {
		p := podIPChangedPredicate()
		Expect(p.Create(event.CreateEvent{Object: transformed(plainPod("regular-pod", "default", "10.0.0.2"))})).
			To(BeFalse())
		Expect(p.Update(event.UpdateEvent{
			ObjectOld: transformed(plainPod("regular-pod", "default", "")),
			ObjectNew: transformed(plainPod("regular-pod", "default", "10.0.0.2")),
		})).To(BeFalse())
	})

	// NVSentinel: preflight/pkg/controller/cache_test.go: TestTransformPodForCache_InactiveNamespace_ReturnsStub
	// A deliberate difference: the gang volume, which only the preflight webhook adds, decides which pods keep their
	// gang fields, in place of the namespaces that enable preflight.
	It("reduces a pod that is not in a gang to the identity that the informer needs", func() {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "worker-0",
				Namespace:       "other-ns",
				UID:             "pod-uid",
				ResourceVersion: "99",
				Annotations:     map[string]string{"big": "annotation"},
				Labels:          map[string]string{"big": "label"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "large"}}},
			Status: corev1.PodStatus{PodIP: "10.0.0.1", Phase: corev1.PodRunning},
		}

		result, err := TransformPod()(pod)
		Expect(err).NotTo(HaveOccurred())

		Expect(result).To(BeIdenticalTo(pod))
		Expect(result).To(Equal(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name:            "worker-0",
			Namespace:       "other-ns",
			UID:             "pod-uid",
			ResourceVersion: "99",
		}}))
	})

	// NVSentinel: preflight/pkg/controller/cache_test.go: TestManagerCacheOptionsKeepsPodCacheClusterWide
	// The lifecycle binary watches the pods of all namespaces with TransformPod (cmd/lifecycle/app/config.go). The spec
	// builds the same informer cache, and reads from it the pods of two namespaces.
	It("keeps the gang pods of every namespace in a cluster-wide Pod cache", func(ctx SpecContext) {
		suffix := utilrand.String(6)
		namespaces := []string{"team-a-" + suffix, "team-b-" + suffix}

		for _, namespace := range namespaces {
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}
			Expect(env.Client.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx context.Context) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, ns))).To(Succeed())
			})

			for _, pod := range []*corev1.Pod{gangPod("worker-0", namespace, ""), plainPod("web-0", namespace, "")} {
				pod.UID = ""
				pod.Labels = map[string]string{"job": "training"}
				pod.Annotations = map[string]string{"scheduler.example/group": "training"}
				pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "main-image"}}
				status := corev1.PodStatus{
					Phase:  corev1.PodRunning,
					PodIP:  "10.0.0.1",
					PodIPs: []corev1.PodIP{{IP: "10.0.0.1"}},
				}

				Expect(env.Client.Create(ctx, pod)).To(Succeed())
				DeferCleanup(func(ctx context.Context) {
					Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod, client.GracePeriodSeconds(0)))).
						To(Succeed())
				})

				// The kubelet runs the pod.
				pod.Status = status
				Expect(env.Client.Status().Update(ctx, pod)).To(Succeed())
			}
		}

		pods, err := cache.New(env.Config, cache.Options{
			Scheme: env.Scheme,
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {Transform: TransformPod()},
			},
		})
		Expect(err).NotTo(HaveOccurred())

		cacheCtx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})

		go func() {
			defer GinkgoRecover()
			defer close(done)

			Expect(pods.Start(cacheCtx)).To(Succeed())
		}()
		DeferCleanup(func() {
			cancel()
			<-done
		})

		for _, namespace := range namespaces {
			Eventually(func(g Gomega) {
				gang := &corev1.Pod{}
				g.Expect(pods.Get(ctx, types.NamespacedName{Namespace: namespace, Name: "worker-0"}, gang)).To(Succeed())
				g.Expect(gang.Labels).To(Equal(map[string]string{"job": "training"}))
				g.Expect(gang.Annotations).To(Equal(map[string]string{"scheduler.example/group": "training"}))
				g.Expect(gang.Spec).To(Equal(corev1.PodSpec{
					NodeName: "node-a",
					Volumes: []corev1.Volume{{
						Name: GangConfigVolumeName,
						VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"},
						}},
					}},
				}))
				g.Expect(gang.Status).To(Equal(corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"}))

				plain := &corev1.Pod{}
				g.Expect(pods.Get(ctx, types.NamespacedName{Namespace: namespace, Name: "web-0"}, plain)).To(Succeed())
				g.Expect(plain.UID).NotTo(BeEmpty())
				g.Expect(plain.ResourceVersion).NotTo(BeEmpty())
				g.Expect(plain.Labels).To(BeEmpty())
				g.Expect(plain.Annotations).To(BeEmpty())
				g.Expect(plain.Spec).To(Equal(corev1.PodSpec{}))
				g.Expect(plain.Status).To(Equal(corev1.PodStatus{}))
			}).Should(Succeed())
		}
	})
})
