package kubeclient

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// node returns a node for the specs of the pure functions, at the resourceVersion 1.
func node(labels, annotations map[string]string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          labels,
		Annotations:     annotations,
	}}
}

// annotate sets one annotation of the node.
func annotate(n *corev1.Node) error {
	n.Annotations = map[string]string{"a": "1"}

	return nil
}

var _ = Describe("NodeMergePatch", func() {
	resourceVersionOriginal := node(nil, nil)
	resourceVersionOriginal.ResourceVersion = "42"
	resourceVersionModified := resourceVersionOriginal.DeepCopy()
	resourceVersionModified.Spec.Unschedulable = true

	projected := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:            "node-1",
		ResourceVersion: "1",
		Labels:          map[string]string{"gpu": "true"},
		Annotations:     map[string]string{"kept": "yes"},
	}}
	projectedModified := projected.DeepCopy()
	projectedModified.Labels["driver.installed"] = "true"

	specOriginal := node(nil, nil)
	specModified := specOriginal.DeepCopy()
	specModified.Spec.Unschedulable = true
	specModified.Spec.Taints = []corev1.Taint{{Key: "held", Effect: corev1.TaintEffectNoSchedule}}

	DescribeTable("returns the patch of the change",
		func(original, modified *corev1.Node, expected string, excluded []string) {
			patch, err := NodeMergePatch(original, modified)
			Expect(err).NotTo(HaveOccurred())

			if expected == "" {
				Expect(patch).To(BeNil(), "equivalent nodes must not cost an API call")

				return
			}

			Expect(patch).To(MatchJSON(expected))

			for _, field := range excluded {
				Expect(string(patch)).NotTo(ContainSubstring(field))
			}
		},
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/no change produces no patch
		Entry("no change produces no patch",
			node(map[string]string{"a": "1"}, map[string]string{"b": "2"}),
			node(map[string]string{"a": "1"}, map[string]string{"b": "2"}), "", nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/adds a label
		Entry("adds a label",
			node(map[string]string{"a": "1"}, nil),
			node(map[string]string{"a": "1", "b": "2"}, nil),
			`{"metadata":{"labels":{"b":"2"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/changes a label without mentioning the others
		Entry("changes a label without mentioning the others",
			node(map[string]string{"a": "1", "b": "2"}, nil),
			node(map[string]string{"a": "9", "b": "2"}, nil),
			`{"metadata":{"labels":{"a":"9"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/removes a label with an explicit null
		Entry("removes a label with an explicit null",
			node(map[string]string{"a": "1", "b": "2"}, nil),
			node(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"b":null}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/adds an annotation
		Entry("adds an annotation",
			node(nil, nil),
			node(nil, map[string]string{"bootstrap": "true"}),
			`{"metadata":{"annotations":{"bootstrap":"true"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/carries labels and annotations in a single patch
		Entry("carries labels and annotations in a single patch",
			node(map[string]string{"a": "1"}, nil),
			node(map[string]string{"a": "2"}, map[string]string{"bootstrap": "true"}),
			`{"metadata":{"annotations":{"bootstrap":"true"},"labels":{"a":"2"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/a nil map and an empty map are the same thing
		Entry("a nil map and an empty map are the same thing",
			node(nil, nil),
			node(map[string]string{}, map[string]string{}), "", nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets a label onto a node that had none
		Entry("sets a label onto a node that had none",
			node(nil, nil),
			node(map[string]string{"a": "1"}, nil),
			`{"metadata":{"labels":{"a":"1"}}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/spec change includes original resource version
		Entry("spec change includes original resource version",
			resourceVersionOriginal, resourceVersionModified,
			`{"metadata":{"resourceVersion":"42"},"spec":{"unschedulable":true}}`, nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/projected fields remain absent
		Entry("projected fields remain absent",
			projected, projectedModified,
			`{"metadata":{"labels":{"driver.installed":"true"}}}`, []string{"annotations", "spec"}),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/sets spec fields
		Entry("sets spec fields",
			specOriginal, specModified,
			`{"metadata":{"resourceVersion":"1"},"spec":{"taints":[{"key":"held","effect":"NoSchedule"}],"unschedulable":true}}`,
			nil),
		// NVSentinel: commons/pkg/kubeclient/nodepatch_test.go: TestNodeMergePatch_ReturnsExpectedPatch/clears spec fields
		Entry("clears spec fields",
			specModified, specOriginal,
			`{"metadata":{"resourceVersion":"1"},"spec":{"taints":null,"unschedulable":null}}`, nil),
	)
})
