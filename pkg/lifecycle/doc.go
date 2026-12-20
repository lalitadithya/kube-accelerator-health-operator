// Package lifecycle gives the cache options of the lifecycle controller.
//
// The lifecycle controller runs three reconcilers in one manager: validation, newnode and gang. The cache keeps only
// the fields that the reconcilers read, and no managed fields. The production cache and the caches of the specs use
// the same options, so a spec that reads a dropped field fails.
//
// A Node keeps its identity, its creation time and its cordon. The validation reconciler reads only whether a Node
// exists, and the newnode reconciler logs the creation time and the cordon. A ValidationRequest keeps its spec, its
// status and the annotation of the trace context. Thus a pass continues the trace of the pass that created the request.
//
// The test resources, such as the Jobs and the custom resources of the test runners, have a cache of their own. Their
// kinds come from the ValidationTests, and the validation reconciler reads the results from any of their fields. So
// this cache keeps each field but the managed fields.
package lifecycle
