// Package celrule compiles and evaluates the CEL rules of the policies, and the passIf expressions of the
// ValidationTests.
//
// An Incident rule reads incident, the view of one entry. An override rule reads report, the view of an incident of a
// call. Both variables have the types of their views. A rule that reads a field that the view lacks, or a value of
// another type, does not compile.
//
// A Node rule reads node, a Pod rule reads pod, and a passIf expression reads status, as unstructured data of the type
// any. The evaluation rejects a result that is not a boolean, and stops at the end of the context or over the cost
// limit [PerCallLimit].
//
// [IncidentRule.Reading] tells whether a rule can need more than one incident of an entry. [IncidentRule.EvaluateType]
// evaluates a rule on the type and the selector of an entry: a result that needs the impacts is true.
//
// [FieldPaths] gives the fields that an expression reads, and a cache keeps only these. A use of the whole object gives
// no paths. A membership test such as 'k' in node.metadata.labels reads only the key k. [UncachedPipelineField] finds
// a field that the cache does not keep for a PipelinePolicy.
package celrule
