package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// gpuFailure is an open failure of a GPU of a node, with the reasons that its reporter gave.
func gpuFailure(reasons ...string) *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{
		Type:   v1alpha1.IncidentTypeDeviceFailed,
		Status: metav1.ConditionTrue,
		Impact: []v1alpha1.Impact{{
			Selector: v1alpha1.EntitySelector{Kind: "GPU", Match: "0000:3b:00.0"},
			Reasons:  reasons,
		}},
	}
}

var _ = Describe("NodeRule", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRuleWithMetadataAndSpecOnly
	It("reads the metadata and the spec of the node", func() {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "slim-node",
				Labels:      map[string]string{"environment": "production"},
				Annotations: map[string]string{"maintenance": "false"},
			},
			Spec: corev1.NodeSpec{
				Unschedulable: true,
				Taints: []corev1.Taint{{
					Key:    "dedicated",
					Value:  "gpu",
					Effect: corev1.TaintEffectNoSchedule,
				}},
			},
		}

		rule, err := NewNodeRule(
			`node.metadata.name == "slim-node" &&
			 node.metadata.labels["environment"] == "production" &&
			 node.metadata.annotations["maintenance"] == "false" &&
			 node.spec.unschedulable &&
			 node.spec.taints.exists(t, t.key == "dedicated")`,
		)
		Expect(err).NotTo(HaveOccurred())

		matched, err := rule.Evaluate(node)
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())
	})

	// The restore of the pruned maps does not invent a map that the node never had: a rule that asks whether the node
	// has annotations at all reads the node, not the cache.
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRule_NodeWithNoAnnotations_ReportsThemAbsent
	It("reports a map that the node does not have as absent", func() {
		rule, err := NewNodeRule(`!has(node.metadata.annotations) && has(node.metadata.labels)`)
		Expect(err).NotTo(HaveOccurred())

		matched, err := rule.Evaluate(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "bare-node",
				Labels: map[string]string{"kubernetes.io/hostname": "bare-node"},
			},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue(),
			"a nil annotations map must stay absent while a populated labels map stays present")
	})

	// A node whose labels and annotations were pruned to empty maps still evaluates the rules that read those maps by
	// key.
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeRule_EmptyMaps_EvaluateGuards
	It("evaluates the guards of a node whose maps were pruned to empty maps", func() {
		rule, err := NewNodeRule(
			`!('nvsentinel.dgxc.nvidia.com/managed' in node.metadata.labels) &&
			 !('quarantinedNodeUncordonedManually' in node.metadata.annotations)`,
		)
		Expect(err).NotTo(HaveOccurred())

		matched, err := rule.Evaluate(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pruned-node",
				Labels:      map[string]string{},
				Annotations: map[string]string{},
			},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())
	})
})

var _ = Describe("NodeFieldPaths", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeFieldPaths
	It("returns the paths of the node that a Node rule reads", func() {
		paths, isComplete, err := NodeFieldPaths(
			`node.metadata.labels["environment"] == "production" && node.spec.unschedulable`)
		Expect(err).NotTo(HaveOccurred())
		Expect(isComplete).To(BeTrue())
		Expect(paths).To(ConsistOf(
			[]string{"metadata", "labels", "environment"},
			[]string{"spec", "unschedulable"},
		))

		_, isComplete, err = NodeFieldPaths(`has(node.metadata) && size(node) > 0`)
		Expect(err).NotTo(HaveOccurred())
		Expect(isComplete).To(BeFalse())

		_, _, err = NodeFieldPaths("node.metadata ==")
		Expect(err).To(MatchError(ContainSubstring("failed to parse expression")))
	})
})

var _ = Describe("IncidentRule", func() {
	// An Incident rule reads one failure of an Incident, where the HealthEvent rule of NVSentinel reads the event: the
	// reasons of an impact take the place of the error codes of the event.
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestEvaluate
	It("evaluates the expression against a failure", func() {
		rule, err := NewIncidentRule(`incident.type == 'DeviceFailed' && ` +
			`incident.impact.exists(i, i.selector.kind == 'GPU' && ('Xid31' in i.reasons || 'Xid42' in i.reasons))`)
		Expect(err).NotTo(HaveOccurred())

		matched, err := rule.Evaluate(gpuFailure("Xid31"))
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeTrue())

		matched, err = rule.Evaluate(gpuFailure("Xid50"))
		Expect(err).NotTo(HaveOccurred())
		Expect(matched).To(BeFalse())
	})

	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_EvaluationError
	It("reports an expression that fails on the failure as an EvaluationError", func() {
		rule, err := NewIncidentRule(`incident.impact[0].selector["missing"].startsWith("value")`)
		Expect(err).NotTo(HaveOccurred())

		_, err = rule.Evaluate(gpuFailure())
		Expect(err).To(HaveOccurred())
		Expect(IsEvaluationError(err)).To(BeTrue())
	})

	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_NonBooleanResult
	It("reports an expression that does not return a boolean as an EvaluationError", func() {
		rule, err := NewIncidentRule(`incident.message`)
		Expect(err).NotTo(HaveOccurred())

		entry := gpuFailure()
		entry.Message = "The GPU fell off the bus"

		_, err = rule.Evaluate(entry)
		Expect(err).To(MatchError(ContainSubstring("expression did not return a boolean")))
		Expect(IsEvaluationError(err)).To(BeTrue())
	})
})

var _ = Describe("CheckBooleanExpression", func() {
	DescribeTable("accepts an expression that can return a boolean",
		func(variable, expression, wantErr string) {
			err := CheckBooleanExpression(variable, expression)
			if wantErr == "" {
				Expect(err).NotTo(HaveOccurred())

				return
			}

			Expect(err).To(MatchError(ContainSubstring(wantErr)))
		},
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/BooleanComparison
		Entry("a boolean comparison", IncidentVar, `incident.type == "DeviceFailed"`, ""),
		// A bare field read is dyn. The type checker cannot prove that it is a boolean, so the check accepts it, and the
		// evaluation rejects a result that is not a boolean.
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/DynFieldRead
		Entry("a dyn field read", IncidentVar, `incident.type`, ""),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/BooleanLiteral
		Entry("a boolean literal", NodeVar, `true`, ""),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/StringLiteral
		Entry("not a string literal", IncidentVar, `"abc"`, "boolean"),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/IntExpression
		Entry("not an int expression", IncidentVar, `1 + 1`, "int"),
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestCheckBooleanExpression/ParseError
		Entry("not an expression that does not parse", IncidentVar, `incident.`, "failed to parse"),
	)
})

var _ = Describe("NewIncidentRule and NewNodeRule", func() {
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNewRule_InvalidExpression
	It("reject an expression that does not parse or does not check", func() {
		_, err := NewIncidentRule("incident.type ==")
		Expect(err).To(MatchError(ContainSubstring("failed to parse expression")))

		_, err = NewNodeRule("invalid.expression")
		Expect(err).To(MatchError(ContainSubstring("failed to check expression")))
	})
})

var _ = Describe("RoundTrip", func() {
	// RoundTrip keeps every field of the failure under its JSON name, also the zero values, and turns numbers into
	// float64. A failure has no number, so a label of a quarantine shows the numbers.
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestRoundTrip
	It("converts a failure to the map that an Incident rule reads", func() {
		entry := &v1alpha1.IncidentEntry{
			Type:    v1alpha1.IncidentTypeDeviceFailed,
			Status:  metav1.ConditionTrue,
			Message: "test-message",
			Impact: []v1alpha1.Impact{
				{
					Selector: v1alpha1.EntitySelector{Kind: "GPU", Match: "0000:3b:00.0"},
					RecoveryLadder: []v1alpha1.RecoveryStep{
						{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
						{Scope: v1alpha1.ScopeNode, Action: "REBOOT"},
					},
					Reasons: []string{"E001", "E002"},
				},
				{Selector: v1alpha1.EntitySelector{Kind: "GPU"}},
			},
		}

		result, err := RoundTrip(entry)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(map[string]any{
			"type":    "DeviceFailed",
			"status":  "True",
			"message": "test-message",
			"impact": []any{
				map[string]any{
					"selector": map[string]any{"kind": "GPU", "match": "0000:3b:00.0"},
					"recoveryLadder": []any{
						map[string]any{"scope": "DEVICE", "action": "COMPONENT_RESET"},
						map[string]any{"scope": "NODE", "action": "REBOOT"},
					},
					"reasons": []any{"E001", "E002"},
				},
				map[string]any{
					"selector":       map[string]any{"kind": "GPU", "match": ""},
					"recoveryLadder": nil,
					"reasons":        nil,
				},
			},
		}))

		label, err := RoundTrip(&v1alpha1.AppliedLabel{Key: "example.com/quarantined", Priority: 3})
		Expect(err).NotTo(HaveOccurred())
		Expect(label).To(Equal(map[string]any{
			"key":      "example.com/quarantined",
			"value":    "",
			"priority": float64(3),
			"order":    float64(0),
		}))
	})
})
