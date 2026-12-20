// Package controller implements the revalidation stage: it validates the node of an Incident with a ValidationRequest
// after the resolution of the failures, and records the condition Revalidated.
//
// The stage ports the validation after a remediation of fault-quarantine. A pass acts only after the resolution of all
// the failures. Then the condition Remediated must have the generation of the Incident, and the reason Succeeded,
// Skipped or Failed. The quarantine stage, not the lifecycle stage, lifts the quarantine after the revalidation.
//
// The rule with the highest priority that matches a failure and has a revalidation section decides once, on all the
// failures and the live Node. No such rule, or a rule with `enabled: false`, writes nothing, so the quarantine holds
// the node. A rule that fails to evaluate fails the pass.
//
// After a remediation that succeeded, one ValidationRequest runs all the tests of the rule. A skipped remediation
// gives Skipped. A failed remediation gives Failed with no validation: the quarantine holds the node until someone
// deletes the Incident. A revalidation that ended is final. The stage creates the request again after a deletion,
// and deletes no request.
//
// Known gaps: a failure that opens again on the same Incident gets no new decision.
package controller
