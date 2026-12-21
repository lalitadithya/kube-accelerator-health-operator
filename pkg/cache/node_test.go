package cache

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// transformNode returns what the Node transform keeps of node for the Node rule expressions.
func transformNode(node *corev1.Node, expressions ...string) *corev1.Node {
	keys := nodecache.NewPruningKeys()
	for _, expression := range expressions {
		keys.AddNodeExpression(expression)
	}

	cached, err := nodeTransform(keys)(node)
	Expect(err).NotTo(HaveOccurred())

	return cached.(*corev1.Node)
}

var _ = Describe("The transform of the nodes", func() {
	ruleNode := func() *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "node-a",
				Labels: map[string]string{
					"scheduler":        "slurm",
					"example.com/pool": "inference",
					"large":            "metadata",
				},
				Annotations: map[string]string{"example.com/team": "alpha", "unrelated": "discard"},
			},
			Spec:   corev1.NodeSpec{Unschedulable: true},
			Status: corev1.NodeStatus{Phase: corev1.NodeRunning},
		}
	}

	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransformRetainsEventAndEvaluatorFields
	It("keeps the identity and the spec of the node, and no label or annotation, when no Node rule reads it", func() {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:            "node-a",
				UID:             types.UID("node-uid"),
				ResourceVersion: "42",
				Labels:          map[string]string{"large": "metadata"},
				Annotations:     map[string]string{"unrelated": "discard"},
			},
			Spec:   corev1.NodeSpec{Unschedulable: true},
			Status: corev1.NodeStatus{Phase: corev1.NodeRunning},
		}

		cached := transformNode(node)
		Expect(cached.Name).To(Equal(node.Name))
		Expect(cached.UID).To(Equal(node.UID))
		Expect(cached.ResourceVersion).To(Equal(node.ResourceVersion))
		Expect(cached.Labels).To(BeEmpty())
		Expect(cached.Annotations).To(BeEmpty())
		Expect(cached.Spec).To(Equal(node.Spec))
		Expect(cached.Status).To(Equal(corev1.NodeStatus{}))
	})

	DescribeTable("keeps only what the Node rules read",
		func(expressions []string, wantLabels, wantAnnotations map[string]string) {
			node := ruleNode()

			cached := transformNode(node, expressions...)
			Expect(cached.Labels).To(Equal(wantLabels))
			Expect(cached.Annotations).To(Equal(wantAnnotations))
			Expect(cached.Spec).To(Equal(node.Spec))
			Expect(cached.Status).To(Equal(corev1.NodeStatus{}))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/no rules
		Entry("no rules", nil, nil, nil),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal label keeps that label and the spec
		Entry("a literal label keeps that label",
			[]string{`"scheduler" in node.metadata.labels && node.metadata.labels["scheduler"] == "slurm"`},
			map[string]string{"scheduler": "slurm"}, map[string]string{}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/literal annotation keeps that annotation and the quarantine annotation
		Entry("a literal annotation keeps that annotation",
			[]string{`"example.com/team" in node.metadata.annotations`},
			map[string]string{}, map[string]string{"example.com/team": "alpha"}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/label prefix keeps every label
		Entry("a label prefix keeps every label",
			[]string{`node.metadata.labels.exists(k, k.startsWith("example.com/"))`},
			ruleNode().Labels, map[string]string{}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/size of the label map keeps every label
		Entry("the size of the label map keeps every label",
			[]string{`size(node.metadata.labels) > 0`}, ruleNode().Labels, map[string]string{}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/computed label key keeps every label
		Entry("a computed label key keeps every label",
			[]string{`node.metadata.labels[node.metadata.name] == "node-a"`}, ruleNode().Labels, map[string]string{}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/status read drops status and keeps spec
		Entry("a read of the status drops the status",
			[]string{`node.status.phase == "Running"`}, map[string]string{}, map[string]string{}),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsOnlyWhatTheRuleReads/unparseable expression keeps every label and annotation
		Entry("an expression that does not parse keeps every label and annotation",
			[]string{`node.metadata.labels[`}, ruleNode().Labels, ruleNode().Annotations),
	)

	DescribeTable("keeps the metadata that the Node rules read",
		func(expressions []string, wantGeneration int64, wantCreated bool) {
			created := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			managedFields := []metav1.ManagedFieldsEntry{
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate},
			}
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:              "node-a",
				UID:               types.UID("node-uid"),
				ResourceVersion:   "42",
				Generation:        3,
				CreationTimestamp: created,
				ManagedFields:     managedFields,
			}}

			cached := transformNode(node, expressions...)
			Expect(cached.Name).To(Equal(node.Name))
			Expect(cached.UID).To(Equal(node.UID))
			Expect(cached.ResourceVersion).To(Equal(node.ResourceVersion))
			Expect(cached.Generation).To(Equal(wantGeneration))

			if wantCreated {
				Expect(cached.CreationTimestamp).To(Equal(created))
			} else {
				Expect(cached.CreationTimestamp).To(Equal(metav1.Time{}))
			}

			Expect(cached.ManagedFields).To(BeNil())
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/no rules keeps only the identity
		Entry("no rules keeps the identity and the creation time", nil, int64(0), true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/generation read keeps generation
		Entry("a read of the generation keeps the generation",
			[]string{`node.metadata.generation == 3`}, int64(3), true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_KeepsMetadataTheRuleReads/label read still keeps the other metadata fields
		Entry("a read of a label still keeps the other metadata fields",
			[]string{`"scheduler" in node.metadata.labels`}, int64(3), true),
		Entry("a read of the managed fields keeps the other metadata, and no managed fields",
			[]string{`size(node.metadata.managedFields) > 0`}, int64(3), true),
	)

	DescribeTable("gives a rule a cached node on which an absent key evaluates to false",
		func(expression string, want bool) {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
				Name:        "node-a",
				Labels:      map[string]string{"large": "metadata"},
				Annotations: map[string]string{"unrelated": "discard"},
			}}

			cached := transformNode(node, expression)

			rule, err := celrule.NewNodeRule(expression)
			Expect(err).NotTo(HaveOccurred())
			Expect(rule.Evaluate(cached)).To(Equal(want))
		},
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label
		Entry("an absent label", `"scheduler" in node.metadata.labels`, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent annotation
		Entry("an absent annotation", `"example.com/team" in node.metadata.annotations`, false),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/absent label negated
		Entry("an absent label, negated", `!("scheduler" in node.metadata.labels)`, true),
		// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestNodeTransform_RuleFields_AbsentKeyEvaluatesFalse/present label
		Entry("a present label", `"large" in node.metadata.labels`, true),
	)
})

var _ = Describe("The Node transform", func() {
	DescribeTable("keeps the fields that the controllers read",
		func(field func(*corev1.Node) any) {
			keys := pruningKeys([]string{"example.com/quarantined"}, nil,
				[]string{`node.metadata.labels["zone"] == "a" && "pool" in node.metadata.annotations`})
			created := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "42", Generation: 3,
					CreationTimestamp: created,
					Labels:            map[string]string{"zone": "a", "example.com/quarantined": "true", "other": "x"},
					Annotations:       map[string]string{"pool": "training", "other": "y"},
					OwnerReferences:   []metav1.OwnerReference{{Kind: "Machine", Name: "machine-a"}},
					ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}},
				Spec: corev1.NodeSpec{Unschedulable: true, PodCIDR: "10.0.0.0/24",
					Taints: []corev1.Taint{{Key: "taint", Effect: corev1.TaintEffectNoSchedule}}},
				Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
					{Type: corev1.NodeConditionType(v1alpha1.IncidentTypeNodeFailed), Status: corev1.ConditionTrue},
				}},
			}

			cached, err := nodeTransform(*keys)(node.DeepCopy())
			Expect(err).NotTo(HaveOccurred())
			Expect(field(cached.(*corev1.Node))).To(Equal(field(node)))
		},
		Entry("the identity, needed by quarantine, drainer, remediation, lifecycle, TTL and node conditions",
			func(n *corev1.Node) any { return []any{n.Name, n.UID, n.ResourceVersion} }),
		Entry("the creation time, needed by lifecycle", func(n *corev1.Node) any { return n.CreationTimestamp }),
		Entry("the metadata that a Node rule can read, needed by quarantine, drainer and remediation",
			func(n *corev1.Node) any { return []any{n.Generation, n.OwnerReferences} }),
		Entry("the labels and the annotations that the Node rules read, needed by quarantine, drainer and remediation",
			func(n *corev1.Node) any { return []any{n.Labels["zone"], n.Annotations["pool"]} }),
		Entry("the label of a quarantine section, needed by quarantine",
			func(n *corev1.Node) any { return n.Labels["example.com/quarantined"] }),
		Entry("the cordon and the taints, needed by quarantine and lifecycle",
			func(n *corev1.Node) any { return []any{n.Spec.Unschedulable, n.Spec.Taints} }),
		Entry("the rest of the spec, needed by the Node rules of quarantine, drainer and remediation",
			func(n *corev1.Node) any { return n.Spec.PodCIDR }),
		Entry("the conditions of the failure types, needed by node conditions", func(n *corev1.Node) any {
			for _, condition := range n.Status.Conditions {
				if condition.Type == corev1.NodeConditionType(v1alpha1.IncidentTypeNodeFailed) {
					return condition
				}
			}

			return nil
		}),
	)

	It("drops the labels, the annotations and the conditions that no controller reads, and the managed fields",
		func() {
			keys := pruningKeys([]string{"example.com/quarantined"}, nil,
				[]string{`node.metadata.labels["zone"] == "a"`})
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"zone": "a", "other": "x"},
					Annotations:   map[string]string{"other": "y"},
					ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}}},
				Status: corev1.NodeStatus{Phase: corev1.NodeRunning,
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
			}

			cached, err := nodeTransform(*keys)(node)
			Expect(err).NotTo(HaveOccurred())
			Expect(cached.(*corev1.Node).Labels).To(Equal(map[string]string{"zone": "a"}))
			Expect(cached.(*corev1.Node).Annotations).To(BeEmpty())
			Expect(cached.(*corev1.Node).ManagedFields).To(BeNil())
			Expect(cached.(*corev1.Node).Status).To(Equal(corev1.NodeStatus{}))
		})
})
