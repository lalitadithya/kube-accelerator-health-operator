package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var _ = Describe("The Node transform", func() {
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransformRetainsEventAndEvaluatorFields
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/no rules
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/status read drops status and keeps spec
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/no rules keeps only the identity
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestNewPruningKeys_KeepsNothingUntilACallerAddsIt
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/spec field names no map key
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/status is recorded and not cached as a key
	// NVSentinel: fault-quarantine/pkg/informer/node_informer_cache_test.go: TestNodeCacheTransform_RetainAll_StripsOnlyStatus
	It("drops the labels, the annotations and the conditions that no controller reads, and the managed fields",
		func() {
			created := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "42", Generation: 3,
					CreationTimestamp: created, Labels: map[string]string{"zone": "a", "other": "x"},
					Annotations:   map[string]string{"other": "y"},
					ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}},
				Spec: corev1.NodeSpec{Unschedulable: true, PodCIDR: "10.0.0.0/24"},
				Status: corev1.NodeStatus{Phase: corev1.NodeRunning,
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
			}

			cached, err := nodeTransform(*pruningKeys([]string{"example.com/quarantined"}, nil, nil))(node.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(cached).To(Equal(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid",
				ResourceVersion: "42"}, Spec: node.Spec}), "with no Node rule")

			cached, err = nodeTransform(*pruningKeys([]string{"example.com/quarantined"}, nil,
				[]string{`node.metadata.labels["zone"] == "a" && node.status.phase == "Running"`}))(node.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(cached).To(Equal(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid",
				ResourceVersion: "42", Generation: 3, CreationTimestamp: created, Labels: map[string]string{"zone": "a"},
				Annotations: map[string]string{}}, Spec: node.Spec}), "with a Node rule that reads a label and the status")
		})
})
