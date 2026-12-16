package celfields

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// chainedLookupExpression is the chained lookup() of the kubernetes-object-monitor chart of NVSentinel, which reaches a
// node through a pod.
const chainedLookupExpression = `
lookup('v1', 'Node', '',
  lookup('v1', 'Pod', resource.metadata.namespace, resource.status.podName).spec.nodeName
).status.conditions.exists(c, c.type == 'Ready' && c.status == 'False')
`

var _ = Describe("LookupTargets", func() {
	DescribeTable("returns the GVKs that an expression reads through lookup(), and their paths",
		func(expression string, want []LookupTarget) {
			compiled := compile(newTestEnv(), expression)

			Expect(LookupTargets(compiled, testResourceVar, testLookupFunc)).To(Equal(want))
		},
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/literal GVK with a field read off the result
		Entry("literal GVK with a field read off the result",
			`lookup('v1', 'Pod', resource.metadata.namespace, resource.spec.podName).spec.nodeName != ''`,
			[]LookupTarget{{APIVersion: "v1", Kind: "Pod", Paths: [][]string{{"spec", "nodeName"}}, Derivable: true}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/group in the apiVersion
		Entry("group in the apiVersion",
			`lookup('apps/v1', 'DaemonSet', 'gpu-operator', 'nvidia-driver').status.numberUnavailable > 0`,
			[]LookupTarget{{
				APIVersion: "apps/v1",
				Kind:       "DaemonSet",
				Paths:      [][]string{{"status", "numberUnavailable"}},
				Derivable:  true,
			}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/chained lookups report both GVKs
		Entry("chained lookups report both GVKs", chainedLookupExpression,
			[]LookupTarget{
				{APIVersion: "v1", Kind: "Node", Paths: [][]string{{"status", "conditions"}}, Derivable: true},
				{APIVersion: "v1", Kind: "Pod", Paths: [][]string{{"spec", "nodeName"}}, Derivable: true},
			}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/reads of one GVK are merged across calls
		Entry("reads of one GVK are merged across calls",
			`lookup('v1', 'Pod', 'ns', 'a').spec.nodeName == `+
				`lookup('v1', 'Pod', 'ns', 'b').spec.nodeName && `+
				`lookup('v1', 'Pod', 'ns', 'a').status.phase == 'Running'`,
			[]LookupTarget{{
				APIVersion: "v1",
				Kind:       "Pod",
				Paths:      [][]string{{"spec", "nodeName"}, {"status", "phase"}},
				Derivable:  true,
			}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/a literal index key is a path segment
		Entry("a literal index key is a path segment",
			`lookup('v1', 'Node', '', 'node-a').metadata.labels['nvidia.com/gpu.present'] == 'true'`,
			[]LookupTarget{{
				APIVersion: "v1",
				Kind:       "Node",
				Paths:      [][]string{{"metadata", "labels", "nvidia.com/gpu.present"}},
				Derivable:  true,
			}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/a membership test narrows a looked-up map the same way
		Entry("a membership test narrows a looked-up map the same way",
			`'nvidia.com/gpu.present' in lookup('v1', 'Node', '', 'node-a').metadata.labels`,
			[]LookupTarget{{
				APIVersion: "v1",
				Kind:       "Node",
				Paths:      [][]string{{"metadata", "labels", "nvidia.com/gpu.present"}},
				Derivable:  true,
			}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/a computed index keeps the parent subtree
		Entry("a computed index keeps the parent subtree",
			`lookup('v1', 'Node', '', 'node-a').metadata.labels[resource.spec.nodeName] == 'true'`,
			[]LookupTarget{{
				APIVersion: "v1",
				Kind:       "Node",
				Paths:      [][]string{{"metadata", "labels"}},
				Derivable:  true,
			}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/result used as a whole is not derivable
		Entry("result used as a whole is not derivable", `lookup('v1', 'Pod', 'ns', 'a') != null`,
			[]LookupTarget{{APIVersion: "v1", Kind: "Pod", Derivable: false}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/one whole-object use makes the GVK underivable
		Entry("one whole-object use makes the GVK underivable",
			`lookup('v1', 'Pod', 'ns', 'a').spec.nodeName != '' && `+
				`size(lookup('v1', 'Pod', 'ns', 'a')) > 3`,
			[]LookupTarget{{APIVersion: "v1", Kind: "Pod", Derivable: false}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/a whole-object use of the watched resource makes every GVK underivable
		Entry("a whole-object use of the watched resource makes every GVK underivable",
			`lookup('v1', 'Pod', 'ns', 'a').spec.nodeName != '' && `+
				`size(resource) > 3 && `+
				`lookup('v1', 'Pod', 'ns', 'a').status.phase == 'Running'`,
			[]LookupTarget{{APIVersion: "v1", Kind: "Pod", Derivable: false}}),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/computed apiVersion cannot be named
		Entry("computed apiVersion cannot be named",
			`lookup(resource.apiVersion, 'Pod', 'ns', 'a').spec.nodeName != ''`, []LookupTarget(nil)),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/computed kind cannot be named
		Entry("computed kind cannot be named", `lookup('v1', resource.kind, 'ns', 'a').spec.nodeName != ''`,
			[]LookupTarget(nil)),
		// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_Expressions_ExtractsGVKsAndPaths/no lookup at all
		Entry("no lookup at all", `resource.status.phase != 'Running'`, []LookupTarget(nil)),
	)

	// The namespace and the name given to lookup() are read off the watched object, so they also survive the pruning of
	// the watched object.
	// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_LookupArguments_StillReadTheResource
	It("keeps the reads of the watched object in the arguments of lookup()", func() {
		compiled := compile(newTestEnv(), chainedLookupExpression)

		paths, ok := FieldPaths(compiled, testResourceVar)

		Expect(ok).To(BeTrue())
		Expect(paths).To(Equal([][]string{{"metadata", "namespace"}, {"status", "podName"}}))
	})

	// The walk stops where the watched object is used as a whole, so a lookup() after that point is never seen, and a
	// lookup() before it names the same GVK. The fields gathered so far, reported as all the fields of that GVK, would
	// prune the rest from its cache entry, and the call after the stop would read them as absent.
	// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_WalkStoppedEarly_DropsThePathsGatheredSoFar
	It("drops the paths gathered before the walk stopped", func() {
		compiled := compile(newTestEnv(),
			`lookup('v1', 'Pod', 'ns', 'a').spec.nodeName != '' && size(resource) > 3 && `+
				`lookup('v1', 'Pod', 'ns', 'a').status.phase == 'Running'`)

		_, ok := FieldPaths(compiled, testResourceVar)
		Expect(ok).To(BeFalse(), "the watched object is used as a whole, so its fields are underivable")

		targets := LookupTargets(compiled, testResourceVar, testLookupFunc)

		Expect(targets).To(HaveLen(1))
		Expect(targets[0].Derivable).To(BeFalse())
		Expect(targets[0].Paths).To(BeNil())
	})

	// An environment with no lookup function, such as the one of the rules, makes every call end a chain like any
	// other, and no call roots one that the cache serves.
	// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_NoLookupFunc_ReturnsNothing
	It("returns nothing when the environment has no lookup function", func() {
		compiled := compile(newTestEnv(), `lookup('v1', 'Pod', 'ns', 'a').spec.nodeName != ''`)

		Expect(LookupTargets(compiled, testResourceVar, "")).To(BeNil())
	})

	// NVSentinel: commons/pkg/celfields/lookups_test.go: TestLookupTargets_NilAST_ReturnsNothing
	It("returns nothing for a nil AST", func() {
		Expect(LookupTargets(nil, testResourceVar, testLookupFunc)).To(BeNil())
	})
})
