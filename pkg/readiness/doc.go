// Package readiness reads the readiness criteria of the new nodes from the file of a ReadinessConfiguration, and
// evaluates them. It ports the readiness criteria of the lifecycle-manager of NVSentinel.
//
// The controller-manager reads the file once, at its start. The decoder refuses a field that the API does not have.
// A file that does not exist, or two criteria with one name, stops the start. A name or an expression out of the
// limits of the API, or a criterion that does not compile, also stops the start. With no file, there is no criterion.
//
// A criterion reads the variable node, and the variable resourceSlices with the ResourceSlices of the node, with the
// functions of package celrule. A node meets the criteria when each criterion returns true, in the order of the file.
// When each read of resourceSlices is a comprehension whose predicate tests the driver at its top, these drivers limit
// the ResourceSlice events and the cache.
//
// The cache of the controller-manager keeps the Node fields that a criterion reads, but never the managed fields. So a
// criterion that reads the managed fields reads a field outside the cache, and Criterion.Uncached names that field.
package readiness
