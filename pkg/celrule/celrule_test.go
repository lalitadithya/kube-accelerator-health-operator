package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// gpuFailure returns an open failure of a GPU of a node, with the reason that its agent gave.
func gpuFailure(reason string) *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{
		Type: v1alpha1.IncidentTypeDeviceFailed,
		Impact: []v1alpha1.Impact{{
			Entity: &v1alpha1.EntitySelector{Kind: "GPU", Match: "0000:3b:00.0"},
			Reason: reason,
			Agent:  "gpu-health-monitor",
		}},
	}
}

// nodeFailure returns an open failure whose selector selects node, with one impact of an agent.
func nodeFailure(node string) *v1alpha1.IncidentEntry {
	return &v1alpha1.IncidentEntry{
		Type:     v1alpha1.IncidentTypeNodeFailed,
		Selector: &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node},
		Impact:   []v1alpha1.Impact{{Reason: "GpuXidError", Agent: "gpu-health-monitor"}},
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
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestEvaluate
	It("evaluates the expression against a failure", func() {
		rule, err := NewIncidentRule(`incident.type == 'DeviceFailed' && ` +
			`incident.impact.exists(i, i.entity.kind == 'GPU' && i.reason in ['Xid31', 'Xid42'])`)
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
		rule, err := NewIncidentRule(`incident.impact[0].entity["missing"].startsWith("value")`)
		Expect(err).NotTo(HaveOccurred())

		_, err = rule.Evaluate(gpuFailure("Xid79"))
		Expect(err).To(HaveOccurred())
		Expect(IsEvaluationError(err)).To(BeTrue())
	})

	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestHealthEventRule_NonBooleanResult
	It("reports an expression that does not return a boolean as an EvaluationError", func() {
		rule, err := NewIncidentRule(`incident.impact[0].agent`)
		Expect(err).NotTo(HaveOccurred())

		_, err = rule.Evaluate(gpuFailure("Xid79"))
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
	// NVSentinel: commons/pkg/celrule/celrule_test.go: TestRoundTrip
	It("converts a failure to the map that an Incident rule reads, and the numbers of a section to float64", func() {
		entry := &v1alpha1.IncidentEntry{
			Type: v1alpha1.IncidentTypeDeviceFailed,
			Impact: []v1alpha1.Impact{
				{
					Entity: &v1alpha1.EntitySelector{Kind: "GPU", Match: "0000:3b:00.0"},
					RecoveryLadder: []v1alpha1.RecoveryStep{
						{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
						{Scope: v1alpha1.ScopeNode, Action: "REBOOT"},
					},
					Reason:   "E001",
					Resolved: true,
					Agent:    "gpu-health-monitor",
				},
				{Entity: &v1alpha1.EntitySelector{Kind: "GPU"}, Agent: "gpu-health-monitor"},
			},
		}

		result, err := RoundTrip(entry)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(map[string]any{
			"type":     "DeviceFailed",
			"selector": nil,
			"impact": []any{
				map[string]any{
					"entity": map[string]any{"kind": "GPU", "match": "0000:3b:00.0"},
					"recoveryLadder": []any{
						map[string]any{"scope": "DEVICE", "action": "COMPONENT_RESET"},
						map[string]any{"scope": "NODE", "action": "REBOOT"},
					},
					"reason":   "E001",
					"resolved": true,
					"agent":    "gpu-health-monitor",
				},
				map[string]any{
					"entity":         map[string]any{"kind": "GPU", "match": ""},
					"recoveryLadder": nil,
					"reason":         "",
					"resolved":       false,
					"agent":          "gpu-health-monitor",
				},
			},
		}))

		section, err := RoundTrip(&v1alpha1.QuarantineStatus{ObservedGeneration: 3})
		Expect(err).NotTo(HaveOccurred())
		Expect(section).To(Equal(map[string]any{
			"plan":               nil,
			"observedGeneration": float64(3),
		}))
	})
})
