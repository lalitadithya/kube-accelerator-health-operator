// Package controller remediates and validates the entities of a drained Incident, with the condition Remediated.
//
// A level-triggered pass holds the lock of pkg/incident/lock. It acts on an Incident that is not deleted or
// paused, with LogCollected Succeeded at the generation or Remediated InProgress. plan takes the rule of
// stage.SelectedEntry: a target for each entity with its merged ladder and occurrence, and the revalidation tests. The
// request names hold the occurrence: a repeat gets new requests.
//
// apply decides on the old steps. While an open entry of a higher type waits for the earlier stages, apply only
// follows the active old requests. Another new plan waits for each active old request that its steps lack. A lower
// type, or no new plan, finishes the old steps first. Then apply runs a ladder from its active step, else each ladder
// in order.
//
// A node step in a device entry escalates its open impacts to the node entry. After a failed test, or a failed step
// with no escalation, an Escalate with no open impact fails the ladder unless an impact has tests.
//
// A TRIPPED breaker of the policy gives InProgress and no step. apply reads no stage condition and deletes no request.
// A pass writes for a new plan, a new request, a breaker wait, an error and the end. A step between them writes
// nothing. An error keeps the stored plan, and the state of Remediated at the generation.
package controller
