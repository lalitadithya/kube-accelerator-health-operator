// Package celrule compiles and evaluates the CEL rules of the policies, and the passIf expressions of the
// ValidationTests.
//
// An Incident rule reads incident: each field of one entry under its JSON name, also a zero value, with the entity of
// an impact as kind and match. A Node rule reads node, and a Pod rule reads pod, as unstructured data. A passIf
// expression reads status: the status of the resource of a test runner. An override rule reads report: an incident of
// a call.
//
// The variables have the type any, so the evaluation rejects a result that is not a boolean. An evaluation stops with
// an error at the end of the context of its caller, or over the cost limit [PerCallLimit].
//
// [IncidentRule.Reading] tells whether a rule can need more than one incident of an entry. [IncidentRule.EvaluateType]
// evaluates a rule on the type and the selector of an entry: a result that needs the impacts is true.
//
// [FieldPaths] gives the fields that an expression reads, and a cache keeps only these. A use of the whole object gives
// no paths. A membership test such as 'k' in node.metadata.labels reads only the key k.
package celrule
