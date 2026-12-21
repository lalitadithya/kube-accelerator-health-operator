package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
)

var _ = Describe("The cache of the test resources", func() {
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
