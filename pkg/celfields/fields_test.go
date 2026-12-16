package celfields

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// gpuOperatorPodPredicate is the predicate of the gpu-operator pod policy of NVSentinel
// (docs/monitoring-critical-operators.md), verbatim.
const gpuOperatorPodPredicate = `
resource.metadata.namespace == 'gpu-operator' &&
has(resource.metadata.ownerReferences) &&
resource.metadata.ownerReferences.exists(r, r.kind == 'DaemonSet') &&
has(resource.spec.nodeName) && resource.spec.nodeName != "" &&
has(resource.status.startTime) &&
now - timestamp(resource.status.startTime) > duration('30m') &&
(
  (resource.status.phase != 'Running' && resource.status.phase != 'Succeeded') ||
  (
    has(resource.status.containerStatuses) &&
    resource.status.containerStatuses.exists(cs,
      has(cs.state.waiting) &&
      has(cs.state.waiting.reason) &&
      cs.state.waiting.reason == 'CrashLoopBackOff'
    )
  )
)
`

// faultQuarantineNodePredicate is the Node rule of the fault-quarantine chart of NVSentinel, verbatim. Both keys are
// guarded with `in`, because a read of an absent key raises `no such key` and does not evaluate to false.
const faultQuarantineNodePredicate = `
!('k8saas.nvidia.com/ManagedByNVSentinel' in node.metadata.labels &&
  node.metadata.labels['k8saas.nvidia.com/ManagedByNVSentinel'] == "false") &&
!('nvsentinel.dgxc.nvidia.com/managed' in node.metadata.labels &&
  node.metadata.labels['nvsentinel.dgxc.nvidia.com/managed'] == "false")
`

// expectFieldPaths runs FieldPaths on expression for objectVar, and checks what it returns.
func expectFieldPaths(expression, objectVar string, want [][]string, wantOK bool) {
	got, ok := FieldPaths(compile(newTestEnv(), expression), objectVar)

	Expect(ok).To(Equal(wantOK))

	if wantOK {
		Expect(got).To(Equal(want))
	} else {
		Expect(got).To(BeNil())
	}
}

var _ = Describe("FieldPaths", func() {
	DescribeTable("returns the paths of the object that an expression reads",
		func(expression string, want [][]string, wantOK bool) {
			expectFieldPaths(expression, testResourceVar, want, wantOK)
		},
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/node-not-ready predicate as shipped
		Entry("node-not-ready predicate as shipped",
			`resource.status.conditions.filter(c, c.type == "Ready" && c.status == "False").size() > 0`,
			[][]string{{"status", "conditions"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/gpu-operator pod predicate
		Entry("gpu-operator pod predicate", gpuOperatorPodPredicate,
			[][]string{
				{"metadata", "namespace"},
				{"metadata", "ownerReferences"},
				{"spec", "nodeName"},
				{"status", "containerStatuses"},
				{"status", "phase"},
				{"status", "startTime"},
			}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/node association
		Entry("node association", `resource.spec.nodeName`, [][]string{{"spec", "nodeName"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/comprehension covers per-element bindings
		Entry("comprehension covers per-element bindings",
			`resource.status.conditions.exists(c, c.type == "Ready" && c.status == "False")`,
			[][]string{{"status", "conditions"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/computed index retains the whole subtree and the key expression
		Entry("computed index retains the whole subtree and the key expression",
			`resource.metadata.labels[resource.spec.nodeName] == "true"`,
			[][]string{{"metadata", "labels"}, {"spec", "nodeName"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/literal index narrows to the entry
		Entry("literal index narrows to the entry", `resource.metadata.labels["gpu-present"] == "true"`,
			[][]string{{"metadata", "labels", "gpu-present"}}, true),
		// A key that contains dots stays one segment, so it cannot be confused with the nested fields
		// metadata.labels.nvidia.com.gpu.present.
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/literal index key containing dots stays a single segment
		Entry("literal index key containing dots stays a single segment",
			`resource.metadata.labels["nvidia.com/gpu.present"] == "true"`,
			[][]string{{"metadata", "labels", "nvidia.com/gpu.present"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/presence test records the tested path
		Entry("presence test records the tested path", `has(resource.spec.nodeName) && resource.spec.nodeName != ""`,
			[][]string{{"spec", "nodeName"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/lookup arguments are resource reads but its result is not
		Entry("lookup arguments are resource reads but its result is not",
			`lookup('v1', 'Pod', resource.metadata.namespace, resource.status.podName).spec.nodeName`,
			[][]string{{"metadata", "namespace"}, {"status", "podName"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/expression that reads nothing
		Entry("expression that reads nothing", `true`, [][]string(nil), true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/opaque use of the whole object fails extraction
		Entry("opaque use of the whole object fails extraction", `size(resource) > 0`, [][]string(nil), false),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/iterating the object itself fails extraction
		Entry("iterating the object itself fails extraction", `resource.all(k, k != "")`, [][]string(nil), false),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/computed index on the whole object fails extraction
		Entry("computed index on the whole object fails extraction", `resource[resource.kind] != null`,
			[][]string(nil), false),
	)

	// The Node rules are written with this shape: an `in` guard that kept the whole map would keep every label in the
	// cache, which is most of the memory of a node.
	DescribeTable("narrows a membership test to the key that it tests",
		func(expression, objectVar string, want [][]string, wantOK bool) {
			expectFieldPaths(expression, objectVar, want, wantOK)
		},
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/guarded read of one label
		Entry("guarded read of one label", `'k' in node.metadata.labels && node.metadata.labels['k'] == "false"`,
			testNodeVar, [][]string{{"metadata", "labels", "k"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/fault-quarantine node predicate as shipped
		Entry("fault-quarantine node predicate as shipped", faultQuarantineNodePredicate, testNodeVar,
			[][]string{
				{"metadata", "labels", "k8saas.nvidia.com/ManagedByNVSentinel"},
				{"metadata", "labels", "nvsentinel.dgxc.nvidia.com/managed"},
			}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/membership alone, with no read of the value
		Entry("membership alone, with no read of the value", `'nvidia.com/gpu.present' in node.metadata.labels`,
			testNodeVar, [][]string{{"metadata", "labels", "nvidia.com/gpu.present"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/annotations are narrowed the same way
		Entry("annotations are narrowed the same way", `'quarantineHealthEvent' in node.metadata.annotations`,
			testNodeVar, [][]string{{"metadata", "annotations", "quarantineHealthEvent"}}, true),
		// The key is not known until the expression runs, so any entry can be the one tested, and the map is kept whole.
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/computed key retains the whole map
		Entry("computed key retains the whole map", `node.spec.providerID in node.metadata.labels`, testNodeVar,
			[][]string{{"metadata", "labels"}, {"spec", "providerID"}}, true),
		// The membership of a list is not a key access, but the element as a path segment does no harm: pruning goes
		// down only into maps, so a list is kept whole.
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/membership of a list records a segment that prunes nothing
		Entry("membership of a list records a segment that prunes nothing", `'Ready' in resource.status.conditions`,
			testResourceVar, [][]string{{"status", "conditions", "Ready"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/membership on the object itself is a top-level field read
		Entry("membership on the object itself is a top-level field read", `'spec' in resource`, testResourceVar,
			[][]string{{"spec"}}, true),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/a whole-object use elsewhere still fails extraction
		Entry("a whole-object use elsewhere still fails extraction", `'k' in node.metadata.labels && size(node) > 3`,
			testNodeVar, [][]string(nil), false),
	)

	// These shapes keep the whole map: a pruning that kept no entry would change what the expression evaluates to.
	DescribeTable("keeps the whole map for an operation on the map",
		func(expression string, want [][]string) {
			got, ok := FieldPaths(compile(newTestEnv(), expression), testNodeVar)

			Expect(ok).To(BeTrue())
			Expect(got).To(Equal(want))
		},
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/size of the map
		Entry("size of the map", `size(node.metadata.labels) > 0`, [][]string{{"metadata", "labels"}}),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/comprehension over the map
		Entry("comprehension over the map", `node.metadata.labels.exists(k, k.startsWith("nvidia.com/"))`,
			[][]string{{"metadata", "labels"}}),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/key built at runtime
		Entry("key built at runtime", `node.metadata.labels["nvidia.com/" + "gpu.present"] == "true"`,
			[][]string{{"metadata", "labels"}}),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/presence of the map itself
		Entry("presence of the map itself", `has(node.metadata.annotations)`, [][]string{{"metadata", "annotations"}}),
	)

	// The iteration variable has the name of the object, so the reads in the body of the loop are of an element of the
	// list, not of the object.
	// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_ShadowedBinding_IgnoresLoopVariable
	It("ignores a loop variable that shadows the object", func() {
		compiled := compile(newTestEnv(), `resource.status.conditions.exists(resource, resource.type == "Ready")`)

		got, ok := FieldPaths(compiled, testResourceVar)

		Expect(ok).To(BeTrue())
		Expect(got).To(Equal([][]string{{"status", "conditions"}}))
	})

	// The walk reads only the variable that the caller names: an expression can read the failure and the node, and
	// only the node is cached.
	// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_ObjectVar_SelectsWhichVariableIsRead
	It("reads only the variable that the caller names", func() {
		compiled := compile(newTestEnv(), `node.metadata.name == resource.spec.nodeName`)

		nodePaths, ok := FieldPaths(compiled, testNodeVar)
		Expect(ok).To(BeTrue())
		Expect(nodePaths).To(Equal([][]string{{"metadata", "name"}}))

		resourcePaths, ok := FieldPaths(compiled, testResourceVar)
		Expect(ok).To(BeTrue())
		Expect(resourcePaths).To(Equal([][]string{{"spec", "nodeName"}}))
	})

	// A variable that nothing binds gives an empty read, not an incomplete one: the expression reads none of that
	// object.
	// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_UnboundVar_ReadsNothing
	It("reads nothing of a variable that the expression does not use", func() {
		compiled := compile(newTestEnv(), `node.metadata.name != ""`)

		paths, ok := FieldPaths(compiled, testResourceVar)

		Expect(ok).To(BeTrue())
		Expect(paths).To(BeNil())
	})

	// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_NilAST_ReturnsIncomplete
	It("reports a nil AST as incomplete", func() {
		_, ok := FieldPaths(nil, testResourceVar)

		Expect(ok).To(BeFalse())
	})
})
