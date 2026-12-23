// Package celrule compiles and evaluates the CEL rules: the Incident and Node rules of the policies, and the passIf
// expressions of the ValidationTests. It ports the celrule package of NVSentinel, with an Incident failure in place of
// the HealthEvent.
//
// An Incident rule reads incident: each field of one failure under its JSON name, also a zero value. An impact has its
// entity as kind and match. A Node rule reads node, and a Pod rule reads pod, as unstructured data. A passIf
// expression reads status: the result of a test.
//
// The variables have the type any, so the type check accepts a dyn result, and the evaluation rejects a result that is
// not a boolean. CriteriaOptions adds the criteria environment of NVSentinel: resourceSlices, quantity(), now(), and
// numbers of two types in one comparison. The NewNode rules and the readiness criteria use it.
//
// The incident service drops an incident that no rule can select. [IncidentRule.Reading] tells from the form of a
// rule whether it can need more than one incident of a failure: an unknown form can need more.
// [IncidentRule.EvaluateType] evaluates a rule with only the type and the selector of a failure. A result that needs
// the impacts is true.
package celrule
