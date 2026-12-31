// Package stage holds the shared code of the pipeline controllers: the reconcile format, the status writes, the stage
// chain, the metrics and the tracing.
//
// A reconcile has four steps:
//
//  1. preconditions: end the reconcile when it cannot start, with no write.
//  2. plan: at a new generation, or with no stored plan, make the whole plan from the spec and the rules.
//  3. apply: do the plan as it is, with no new checks.
//  4. persist: write the status and the condition once, at the end, when they changed.
//
// Only the persist step writes.
//
// A stage reads the other stages only through their conditions and the spec, never their statuses. It starts when
// the condition of the stage before it has the Incident generation; Reports also checks its reason.
//
// SelectedEntry gives the entry of a plan; TypeRank orders two types. IncidentRequests finds the Incidents of a
// node, and InputsChanged passes only their updates that change an input of the controller.
//
// Record writes the status and condition of a stage in one server-side apply, with the generation of its plan.
// AddRequests keeps one request for each impact.
//
// RegisterTransitions adds 0 for each reason.
package stage
