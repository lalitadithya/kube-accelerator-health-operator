// Package celrule compiles and evaluates the CEL rules: the Incident and Node rules of the policies, and the passIf
// expressions of the ValidationTests. It ports the celrule package of NVSentinel: the failure of an Incident takes the
// place of the HealthEvent.
//
// An Incident rule reads incident: each field of one failure under its JSON name, also a zero value. An impact has its
// entity as kind and match, and its agent apart from its reason. A Node rule reads node: the Node as unstructured
// data. A passIf expression reads status: the result of a test.
//
// The variables have the type any, so the type check accepts a dyn result. The evaluation rejects a result that is not
// a boolean. An EvaluationError means that the same input gives the same error again.
//
// The incident service drops an incident that no rule can select. Thus it must know whether a rule can need more than
// one incident of a failure. [IncidentRule.Reading] tells it from the form of the rule: an unknown form can need more.
// [IncidentRule.EvaluateType] evaluates a rule with only the type and the selector of a failure. A result that needs
// the impacts is true.
package celrule
