package kubeclient

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("NodeMergePatch, for maps that become empty", func() {
	nodeWithMaps := func(labels, annotations map[string]string) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{
			Name:        "node-a",
			Labels:      labels,
			Annotations: annotations,
		}}
	}

	// The removal of the last entry of a map deletes that entry, not the map. A caller patches from a projection of the
	// cached node, and the live node has labels that the projection never had: hostname, zone, instance type. A patch of
	// "labels": null deletes all of them.
	DescribeTable("deletes the entry, not the map",
		func(original, modified *corev1.Node, want string) {
			patch, err := NodeMergePatch(original, modified)

			Expect(err).NotTo(HaveOccurred())
			Expect(patch).To(MatchJSON(want))
			Expect(string(patch)).NotTo(ContainSubstring(`"labels":null`),
				"a null map deletes every label on the live node")
			Expect(string(patch)).NotTo(ContainSubstring(`"annotations":null`),
				"a null map deletes every annotation on the live node")
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/one of two labels removed
		Entry("one of two labels removed",
			nodeWithMaps(map[string]string{"a": "1", "b": "2"}, nil),
			nodeWithMaps(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"b":null}}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/every label removed
		Entry("every label removed",
			nodeWithMaps(map[string]string{"a": "1", "b": "2"}, nil),
			nodeWithMaps(map[string]string{}, nil),
			`{"metadata":{"labels":{"a":null,"b":null}}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/sole label removed
		Entry("sole label removed",
			nodeWithMaps(map[string]string{"only": "1"}, nil),
			nodeWithMaps(map[string]string{}, nil),
			`{"metadata":{"labels":{"only":null}}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/every annotation removed
		Entry("every annotation removed",
			nodeWithMaps(nil, map[string]string{"x": "1"}),
			nodeWithMaps(nil, map[string]string{}),
			`{"metadata":{"annotations":{"x":null}}}`),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_RemovingLastEntry_DeletesEntryNotMap/label added to a node that had none
		Entry("label added to a node that had none",
			nodeWithMaps(map[string]string{}, nil),
			nodeWithMaps(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"a":"1"}}}`),
	)

	// A map that the caller never touched is not patched at all, so a projection with no map cannot write its gap over
	// the live object.
	// NVSentinel: commons/pkg/kubeclient/nodepatch_emptymap_test.go: TestNodeMergePatch_UntouchedNilMaps_ProduceNoPatch
	It("produces no patch for maps that the caller did not touch", func() {
		unchanged := nodeWithMaps(nil, nil)

		patch, err := NodeMergePatch(unchanged, unchanged.DeepCopy())

		Expect(err).NotTo(HaveOccurred())
		Expect(patch).To(BeNil(), "two nodes that agree need no patch")
	})
})
