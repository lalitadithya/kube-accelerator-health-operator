// Package stage holds the shared code of the pipeline controllers: the pass format, the status writes, the stage
// chain, the metrics and the tracing.
//
// A pass has five steps, except in the level-triggered quarantine, drainer and remediation:
//
//  1. checkPreconditions: end the pass when it cannot start.
//  2. decide: evaluate the policy, and return a decision with its condition.
//  3. persistDecision: write a new decision with its condition, and end the pass.
//  4. execute: apply the decision as is, with no new checks.
//  5. persistCondition: write the condition when it changed or has an older generation.
//
// Only the persist steps write. A pass takes one action at most.
//
// A stage reads the other stages only through their conditions and the spec, never their sections. It starts when
// the condition of the stage before it has the Incident generation; Reports also checks its reason.
//
// SelectedEntry gives the entry of a plan, and TypeRank orders two types. IncidentRequests finds the Incidents of a
// node, and InputsChanged passes only their updates that change an input of the controller.
//
// Record writes the section and the condition of a stage in one server-side apply. A condition keeps its own
// generation. AddRequests keeps the stored requests.
//
// RegisterTransitions adds 0 for each reason.
package stage
