package cache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("The Node metadata transform of the apiserver", func() {
	It("keeps only the name, the UID and the resourceVersion of the Node", func() {
		metadata := NodeMetadata()
		metadata.ObjectMeta = metav1.ObjectMeta{
			Name:            "node-a",
			UID:             "node-uid",
			ResourceVersion: "42",
			Generation:      3,
			Labels:          map[string]string{"zone": "a"},
			Annotations:     map[string]string{"note": "b"},
			OwnerReferences: []metav1.OwnerReference{{Name: "owner"}},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		}

		cached, err := nodeMetadataTransform(metadata.DeepCopy())
		Expect(err).NotTo(HaveOccurred())

		expected := NodeMetadata()
		expected.ObjectMeta = metav1.ObjectMeta{
			Name:            "node-a",
			UID:             "node-uid",
			ResourceVersion: "42",
		}
		Expect(cached).To(Equal(expected))
	})
})
