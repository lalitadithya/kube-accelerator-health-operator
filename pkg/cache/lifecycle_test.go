package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

var _ = Describe("The view of the lifecycle controller", func() {
	It("keeps the identity, the creation time and the cordon of a Node, and drops the others", func() {
		created := metav1.NewTime(time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC))
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "5",
				CreationTimestamp: created, Labels: map[string]string{"a": "b"},
				Annotations:   map[string]string{"c": "d"},
				ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}},
			Spec: corev1.NodeSpec{Unschedulable: true, PodCIDR: "10.0.0.0/24",
				Taints: []corev1.Taint{{Key: "k", Effect: corev1.TaintEffectNoSchedule}}},
			Status: corev1.NodeStatus{Capacity: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")}},
		}

		kept, err := lifecycleNode(node)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "5",
				CreationTimestamp: created},
			Spec: corev1.NodeSpec{Unschedulable: true},
		}))

		_, err = lifecycleNode(&corev1.Pod{})
		Expect(err).To(MatchError(ContainSubstring("expected node object")))
	})

	It("keeps the spec, the status and the trace context of a ValidationRequest, and drops the labels, the other "+
		"annotations, the owner references and the managed fields", func() {
		traceparent := "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
		request := &v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a-a1", UID: "request-uid", ResourceVersion: "9",
				Labels:          map[string]string{"a": "b"},
				Annotations:     map[string]string{"c": "d", tracing.Annotation: traceparent},
				OwnerReferences: []metav1.OwnerReference{{Kind: "Incident", Name: "node-a"}},
				ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "revalidation"}}},
			Spec: v1alpha1.ValidationRequestSpec{Tests: []string{"dcgm-diag"},
				Targets: []v1alpha1.ValidationTarget{{Name: "node-a"}}},
			Status: v1alpha1.ValidationRequestStatus{Phase: v1alpha1.ValidationPhaseRunning},
		}
		want := request.DeepCopy()
		want.Labels, want.OwnerReferences, want.ManagedFields = nil, nil, nil
		want.Annotations = map[string]string{tracing.Annotation: traceparent}

		kept, err := lifecycleValidationRequest(request)

		Expect(err).NotTo(HaveOccurred())
		Expect(kept).To(Equal(want))

		_, err = lifecycleValidationRequest(&corev1.Pod{})
		Expect(err).To(MatchError(ContainSubstring("expected a ValidationRequest")))
	})

	It("watches the test resources in the namespace of the tests, with each field but the managed fields", func() {
		options := TestObjectOptions("tests")
		Expect(options.DefaultNamespaces).To(Equal(map[string]ctrlcache.Config{"tests": {}}))

		stripped, err := options.DefaultTransform(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod",
			Labels:        map[string]string{"batch.kubernetes.io/controller-uid": "job-uid"},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}}})
		Expect(err).NotTo(HaveOccurred())
		Expect(stripped).To(Equal(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-pod",
			Labels: map[string]string{"batch.kubernetes.io/controller-uid": "job-uid"}}}))

		Expect(TestObjectOptions("").DefaultNamespaces).To(BeEmpty())
	})
})
