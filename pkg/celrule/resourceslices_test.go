package celrule

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The expressions of the specs of WatchResourceSlices.
const (
	// gpuDriver reads the ResourceSlices of the GPU driver.
	gpuDriver = `resourceSlices.exists(s, s.spec.driver == "gpu.nvidia.com" && size(s.spec.devices) > 0)`
	// netDriver reads the ResourceSlices of a network driver, with the literal first.
	netDriver = `resourceSlices.exists(s, "dra.net" == s.spec.driver)`
	// startsWith reads the ResourceSlices of the drivers with a prefix.
	startsWith = `resourceSlices.exists(s, s.spec.driver.startsWith("gpu"))`
)

var _ = Describe("WatchResourceSlices", func() {
	DescribeTable("finds the drivers of the only ResourceSlices that the expressions read, or every driver",
		func(expressions []string, want ResourceSliceWatch) {
			Expect(WatchResourceSlices(expressions)).To(Equal(want))
		},
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/equality
		Entry(
			"an equality, in a conjunction",
			[]string{gpuDriver},
			ResourceSliceWatch{Enabled: true, Drivers: []string{"gpu.nvidia.com"}},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/reversed equality
		Entry(
			"an equality with the literal first",
			[]string{netDriver},
			ResourceSliceWatch{Enabled: true, Drivers: []string{"dra.net"}},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/in list
		Entry(
			"a list of drivers",
			[]string{`resourceSlices.exists(s, s.spec.driver in ["b.example.com", "a.example.com"])`},
			ResourceSliceWatch{Enabled: true, Drivers: []string{"a.example.com", "b.example.com"}},
		),
		Entry(
			"a filter, an exists_one, and a map with a filter",
			[]string{
				`resourceSlices.filter(s, s.spec.driver == "a.example.com").size() > 0`,
				`resourceSlices.exists_one(s, s.spec.driver == "b.example.com" && has(s.spec.devices))`,
				`resourceSlices.map(s, s.spec.driver == "c.example.com", s.spec.pool.name).size() > 0`,
			},
			ResourceSliceWatch{Enabled: true, Drivers: []string{"a.example.com", "b.example.com", "c.example.com"}},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/union across criteria, node-only criterion ignored
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/same driver in two criteria is listed once
		Entry(
			"the drivers of all the expressions, each one time",
			[]string{
				gpuDriver,
				`has(node.spec.unschedulable)`,
				netDriver,
				`resourceSlices.exists_one(s, s.spec.driver == "gpu.nvidia.com")`,
			},
			ResourceSliceWatch{Enabled: true, Drivers: []string{"dra.net", "gpu.nvidia.com"}},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/no driver test
		Entry("every driver with no driver test", []string{`size(resourceSlices) > 0`}, ResourceSliceWatch{Enabled: true}),
		Entry(
			"every driver with a predicate that has no driver test",
			[]string{`resourceSlices.exists(s, size(s.spec.devices) > 0)`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/inequality
		Entry(
			"every driver with an inequality",
			[]string{`resourceSlices.exists(s, s.spec.driver != "x")`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/negated equality
		Entry(
			"every driver with a negated equality",
			[]string{`resourceSlices.exists(s, !(s.spec.driver == "x"))`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/computed comparand
		Entry(
			"every driver with a driver test that is not a literal",
			[]string{`resourceSlices.exists(s, s.spec.driver == node.metadata.labels["d"])`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/literal and non-literal test in one criterion
		Entry(
			"every driver with a disjunction of a driver test and another driver test",
			[]string{`resourceSlices.exists(s, s.spec.driver == "a" || s.spec.driver.startsWith("b"))`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/one derivable criterion and one that is not
		Entry(
			"every driver when one expression has no driver test",
			[]string{gpuDriver, startsWith},
			ResourceSliceWatch{Enabled: true},
		),
		Entry(
			"every driver with a disjunction that reads the devices of other drivers",
			[]string{`resourceSlices.exists(s, s.spec.driver == "a" || size(s.spec.devices) > 0)`},
			ResourceSliceWatch{Enabled: true},
		),
		Entry(
			"every driver with a disjunction of driver tests under the conjunction",
			[]string{`resourceSlices.exists(s, (s.spec.driver == "a" || s.spec.driver == "b") && has(s.spec.devices))`},
			ResourceSliceWatch{Enabled: true},
		),
		Entry(
			"every driver with all, which a slice of another driver makes false",
			[]string{`resourceSlices.all(s, s.spec.driver == "gpu.nvidia.com")`},
			ResourceSliceWatch{Enabled: true},
		),
		Entry(
			"every driver with an index",
			[]string{`resourceSlices[0].spec.driver == "gpu.nvidia.com"`},
			ResourceSliceWatch{Enabled: true},
		),
		Entry(
			"every driver with a map that has no filter",
			[]string{`resourceSlices.map(s, s.spec.driver).exists(d, d == "gpu.nvidia.com")`},
			ResourceSliceWatch{Enabled: true},
		),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/node only
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/name only in a string literal
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/name only in a comment
		Entry(
			"no ResourceSlice when no expression reads them",
			[]string{
				`has(node.spec.unschedulable)`,
				`"resourceSlices" in node.metadata.labels`,
				"// resourceSlices\ntrue",
			},
			ResourceSliceWatch{},
		),
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: TestBuildReadinessProgramsResourceSliceWatch/undeclared lower-case variant
	It("fails for an expression that does not check", func() {
		_, err := WatchResourceSlices([]string{`size(resourceslices) > 0`})

		Expect(err).To(MatchError(ContainSubstring("undeclared reference to 'resourceslices'")))
	})
})
