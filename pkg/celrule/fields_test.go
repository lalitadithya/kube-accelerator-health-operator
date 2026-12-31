package celrule

import (
	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/ext"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The variable and the function of a rule on any object, for the specs of FieldPaths.
const (
	// testResourceVar is the variable of a rule on any object.
	testResourceVar = "resource"
	// testLookupFunc is the function of a rule on any object that reads another object.
	testLookupFunc = "lookup"
)

// newTestEnv returns an environment with both object variables, the lookup() function and the string extensions.
func newTestEnv() *cel.Env {
	env, err := cel.NewEnv(
		cel.Variable(testResourceVar, cel.DynType),
		cel.Variable(NodeVar, cel.DynType),
		cel.Variable("now", cel.TimestampType),
		cel.Function(
			testLookupFunc,
			cel.Overload(
				"lookup_string_string_string_string",
				[]*cel.Type{cel.StringType, cel.StringType, cel.StringType, cel.StringType},
				cel.DynType,
			),
		),
		ext.Strings(),
	)
	Expect(err).NotTo(HaveOccurred())

	return env
}

// mustCompile parses and checks expression, and fails the spec when it does not build.
func mustCompile(env *cel.Env, expression string) *cel.Ast {
	compiled, issues := env.Compile(expression)
	Expect(issues.Err()).NotTo(HaveOccurred())

	return compiled
}

// expectFieldPaths runs FieldPaths on expression for objectVar, and checks what it returns.
func expectFieldPaths(expression, objectVar string, want [][]string, wantOK bool) {
	got, ok := FieldPaths(mustCompile(newTestEnv(), expression), objectVar)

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
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/comprehension covers per-element bindings
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/node-not-ready predicate as shipped
		Entry(
			"comprehension covers per-element bindings",
			`resource.status.conditions.exists(c, c.type == "Ready" && c.status == "False")`,
			[][]string{{"status", "conditions"}},
			true,
		),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/computed index retains the whole subtree and the key expression
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/key built at runtime
		Entry(
			"computed index retains the whole subtree and the key expression",
			`resource.metadata.labels[resource.spec.nodeName] == "true"`,
			[][]string{{"metadata", "labels"}, {"spec", "nodeName"}},
			true,
		),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/literal index key containing dots stays a single segment
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/node association
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/literal index narrows to the entry
		Entry(
			"literal index key with dots stays a single segment",
			`resource.metadata.labels["nvidia.com/gpu.present"] == "true"`,
			[][]string{{"metadata", "labels", "nvidia.com/gpu.present"}},
			true,
		),
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_Expressions_ExtractsExpectedPaths/opaque use of the whole object fails extraction
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/a whole-object use elsewhere still fails extraction
		Entry("opaque use of the whole object fails extraction", `size(resource) > 0`, [][]string(nil), false),
	)

	DescribeTable("narrows a membership test to the key that it tests",
		func(expression, objectVar string, want [][]string, wantOK bool) {
			expectFieldPaths(expression, objectVar, want, wantOK)
		},
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/guarded read of one label
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/fault-quarantine node predicate as shipped
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/membership alone, with no read of the value
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/annotations are narrowed the same way
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MembershipTest_NarrowsToTheTestedKey/membership of a list records a segment that prunes nothing
		// NVSentinel: commons/pkg/celrule/celrule_test.go: TestNodeFieldPaths
		Entry(
			"guarded read of one label",
			`'k' in node.metadata.labels && node.metadata.labels['k'] == "false"`,
			NodeVar,
			[][]string{{"metadata", "labels", "k"}},
			true,
		),
	)

	DescribeTable("keeps the whole map for an operation on the map",
		func(expression string, want [][]string) {
			got, ok := FieldPaths(mustCompile(newTestEnv(), expression), NodeVar)

			Expect(ok).To(BeTrue())
			Expect(got).To(Equal(want))
		},
		// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_MapLevelOperations_RetainTheWholeMap/comprehension over the map
		Entry(
			"comprehension over the map",
			`node.metadata.labels.exists(k, k.startsWith("nvidia.com/"))`,
			[][]string{{"metadata", "labels"}},
		),
	)

	// NVSentinel: commons/pkg/celfields/fields_test.go: TestFieldPaths_ShadowedBinding_IgnoresLoopVariable
	It("ignores a loop variable that shadows the object", func() {
		compiled := mustCompile(newTestEnv(), `resource.status.conditions.exists(resource, resource.type == "Ready")`)

		got, ok := FieldPaths(compiled, testResourceVar)

		Expect(ok).To(BeTrue())
		Expect(got).To(Equal([][]string{{"status", "conditions"}}))
	})
})
