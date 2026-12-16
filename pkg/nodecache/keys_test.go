package nodecache

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Keys", func() {
	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestNewPruningKeys_KeepsNothingUntilACallerAddsIt
	It("keeps nothing until a caller adds it", func() {
		keys := NewPruningKeys()

		Expect(keys.PruneLabels()).To(BeTrue())
		Expect(keys.PruneAnnotations()).To(BeTrue())
		Expect(keys.PruneManagedFields()).To(BeTrue())
		Expect(keys.HasNodeRule()).To(BeFalse())
		Expect(keys.RetainedLabelNames()).To(Equal("[]"))
		Expect(keys.RetainLabels(nil, nil)).To(BeNil())
		Expect(keys.RetainLabels(map[string]string{"scheduler": "slurm"}, nil)).To(BeEmpty())
	})

	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestZeroKeys_DoesNotPrune
	It("does not prune with the zero value", func() {
		var keys Keys

		keys.AddLabel("scheduler")
		keys.AddAnnotation("example.com/team")

		Expect(keys.PruneLabels()).To(BeFalse())
		Expect(keys.PruneAnnotations()).To(BeFalse())
		Expect(keys.PruneManagedFields()).To(BeFalse())
		Expect(keys.RetainedLabelNames()).To(Equal(allRetained))
		Expect(keys.RetainedAnnotationNames()).To(Equal(allRetained))

		labels := map[string]string{"scheduler": "slurm", "other": "kept"}
		Expect(keys.RetainLabels(labels, nil)).To(Equal(labels))
	})

	Describe("AddNodeExpression", func() {
		labels := map[string]string{
			"scheduler":        "slurm",
			"example.com/pool": "inference",
			"large":            "metadata",
		}
		annotations := map[string]string{
			"example.com/team": "alpha",
			"unrelated":        "drop",
		}

		// fieldShape is what one Node expression makes the keys keep.
		type fieldShape struct {
			wantLabels       map[string]string
			wantAnnotations  map[string]string
			pruneLabels      bool
			pruneAnnotations bool
			keepAllLabels    bool
			keepAllAnns      bool
			readsStatus      bool
			incomplete       bool
			parseError       bool
		}

		DescribeTable("keeps the fields of the shape that the expression reads",
			func(expression string, want fieldShape) {
				keys := NewPruningKeys()
				effect := keys.AddNodeExpression(expression)

				Expect(keys.HasNodeRule()).To(BeTrue())
				Expect(keys.PruneLabels()).To(Equal(want.pruneLabels))
				Expect(keys.PruneAnnotations()).To(Equal(want.pruneAnnotations))
				Expect(keys.RetainLabels(labels, nil)).To(Equal(want.wantLabels))
				Expect(keys.RetainAnnotations(annotations, nil)).To(Equal(want.wantAnnotations))
				Expect(effect.Expression).To(Equal(expression))
				Expect(effect.KeepAllLabels).To(Equal(want.keepAllLabels))
				Expect(effect.KeepAllAnnotations).To(Equal(want.keepAllAnns))
				Expect(effect.ReadsStatus).To(Equal(want.readsStatus))
				Expect(effect.Incomplete).To(Equal(want.incomplete))
				Expect(effect.ParseError != nil).To(Equal(want.parseError))
				Expect(keys.Effects()).To(HaveLen(1))
			},
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal label and its in guard
			Entry("literal label and its in guard",
				`"scheduler" in node.metadata.labels && node.metadata.labels["scheduler"] == "slurm"`,
				fieldShape{
					wantLabels:       map[string]string{"scheduler": "slurm"},
					wantAnnotations:  map[string]string{},
					pruneLabels:      true,
					pruneAnnotations: true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/literal annotation
			Entry("literal annotation", `"example.com/team" in node.metadata.annotations`,
				fieldShape{
					wantLabels:       map[string]string{},
					wantAnnotations:  map[string]string{"example.com/team": "alpha"},
					pruneLabels:      true,
					pruneAnnotations: true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/label prefix
			Entry("label prefix", `node.metadata.labels.exists(k, k.startsWith("example.com/"))`,
				fieldShape{
					wantLabels:       labels,
					wantAnnotations:  map[string]string{},
					pruneAnnotations: true,
					keepAllLabels:    true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/size of the label map
			Entry("size of the label map", `size(node.metadata.labels) > 0`,
				fieldShape{
					wantLabels:       labels,
					wantAnnotations:  map[string]string{},
					pruneAnnotations: true,
					keepAllLabels:    true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/computed label key
			Entry("computed label key", `node.metadata.labels[node.metadata.name] == "node-a"`,
				fieldShape{
					wantLabels:       labels,
					wantAnnotations:  map[string]string{},
					pruneAnnotations: true,
					keepAllLabels:    true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/spec field names no map key
			Entry("spec field names no map key", `node.spec.unschedulable`,
				fieldShape{
					wantLabels:       map[string]string{},
					wantAnnotations:  map[string]string{},
					pruneLabels:      true,
					pruneAnnotations: true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/status is recorded and not cached as a key
			Entry("status is recorded and not cached as a key", `node.status.phase == "Running"`,
				fieldShape{
					wantLabels:       map[string]string{},
					wantAnnotations:  map[string]string{},
					pruneLabels:      true,
					pruneAnnotations: true,
					readsStatus:      true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/the whole node
			Entry("the whole node", `size(node) > 0`,
				fieldShape{
					wantLabels:      labels,
					wantAnnotations: annotations,
					keepAllLabels:   true,
					keepAllAnns:     true,
					readsStatus:     true,
					incomplete:      true,
				}),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_FieldShapes/expression that does not parse
			Entry("expression that does not parse", `node.metadata.labels[`,
				fieldShape{
					wantLabels:      labels,
					wantAnnotations: annotations,
					keepAllLabels:   true,
					keepAllAnns:     true,
					parseError:      true,
				}),
		)

		DescribeTable("keeps the managed fields only when a rule can read them",
			func(expression string, wantPruneFields bool) {
				keys := NewPruningKeys()
				keys.AddNodeExpression(expression)

				Expect(keys.PruneManagedFields()).To(Equal(wantPruneFields))
			},
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/label read
			Entry("label read", `"scheduler" in node.metadata.labels`, true),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/plain metadata field
			Entry("plain metadata field", `node.metadata.generation == 3`, true),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/managedFields read
			Entry("managedFields read", `size(node.metadata.managedFields) > 0`, false),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/whole metadata
			Entry("whole metadata", `has(node.metadata)`, false),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/whole node
			Entry("whole node", `size(node) > 0`, false),
			// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_ManagedFields/does not parse
			Entry("does not parse", `node.metadata.labels[`, false),
		)

		// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddNodeExpression_OneWideRule_KeepsEveryLabel
		It("keeps every label when one rule reads the whole label map", func() {
			keys := NewPruningKeys()
			keys.AddNodeExpression(`"scheduler" in node.metadata.labels`)
			keys.AddNodeExpression(`size(node.metadata.labels) > 0`)

			Expect(keys.PruneLabels()).To(BeFalse())
			Expect(keys.RetainedLabelNames()).To(Equal(allRetained))

			labels := map[string]string{"kubernetes.io/arch": "amd64"}
			Expect(keys.RetainLabels(labels, nil)).To(Equal(labels))
		})
	})

	// NVSentinel: commons/pkg/nodecache/keys_test.go: TestAddLabel_KeepsOnlyTheNamedKey
	It("keeps only the label keys that a caller adds", func() {
		keys := NewPruningKeys()
		keys.AddLabel("scheduler")
		keys.AddLabel("")

		Expect(keys.RetainLabels(map[string]string{
			"scheduler": "slurm",
			"other":     "drop",
		}, nil)).To(Equal(map[string]string{"scheduler": "slurm"}))
		Expect(keys.RetainedLabelNames()).To(Equal("[scheduler]"))
	})
})
