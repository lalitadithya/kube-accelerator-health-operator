// Package override ports the override transformer of NVSentinel: it applies the rules of the incident service to the
// incidents of a call.
//
// The apiserver reads the OverrideConfiguration file at its start. A bad file stops the start: no file, an unknown
// field, no rule, or two rules with one name. So does a bad rule: no compile, a type other than bool, no field, or a
// value that a rule cannot set.
//
// A rule reads report: an incident of the call, as its IncidentReport has it. The rules run after the authentication,
// the RBAC and the validation interceptors, so a rule can raise an INFO incident. The first rule that matches an
// incident sets its status, its ladder, or both, in a copy. A rule that fails to evaluate fails the call. A change of
// the rules can give a stored fault another ladder: then the service refuses its reports, as for an agent.
//
// The rate limits count the call as the agent sent it. The history keeps the copy, with its rule in the annotation
// override-rule.
//
// The status holds isFatal and isHealthy of NVSentinel, and the ladder holds recommendedAction,
// customRecommendedAction and escalationActions. No remediation is INFO, not NONE.
package override
