// Package celrule compiles and evaluates the CEL rules of the policies, and the passIf expressions of the
// ValidationTests. It ports the celrule package of NVSentinel.
//
// An Incident rule reads incident: each field of one failure under its JSON name, also a zero value, with the entity of
// an impact as kind and match. A Node rule reads node, and a Pod rule reads pod, as unstructured data. A passIf
// expression reads status: the result of a test. An override rule reads report: an incident of a call, as its
// IncidentReport has it.
//
// The variables have the type any, so the evaluation rejects a result that is not a boolean. An override rule must
// have the type bool. CriteriaOptions adds the criteria functions of NVSentinel.
//
// An evaluation stops with an error at the end of the context of its caller, or over the cost limit [PerCallLimit] of
// Kubernetes. [ProgramOptions] also gives these limits to the minCountExpr of a gang.
//
// For the drops of the incident service, [IncidentRule.Reading] tells whether a rule can need more than one incident of
// a failure. [IncidentRule.EvaluateType] evaluates a rule on the type and the selector of a failure: a result that
// needs the impacts is true.
package celrule
