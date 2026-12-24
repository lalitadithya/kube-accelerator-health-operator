// Package controller remediates and validates the entities of a drained Incident, with the condition Remediated.
//
// A level-triggered pass holds the lock of package incidentlock. It acts on an Incident that is not deleted or
// paused, with LogCollected Succeeded at the generation or Remediated InProgress. plan takes the rule of
// stage.SelectedEntry: a target for each entity with its merged ladder, and the tests of the revalidation rule.
//
// apply first decides on the old steps. While an open entry of a higher type waits for the earlier stages, apply only
// follows the active old requests. Another new plan waits for each active old request that its steps lack. A lower
// type, or no new plan, finishes the old steps first. Then apply runs the new steps: a ladder from its active step,
// else each ladder in order.
//
// A node step in a device entry is an Escalate: the incident controller copies the open impacts to the node entry.
// After a failed test, an Escalate with no open impact fails the ladder, unless an impact has tests.
//
// A TRIPPED breaker of the policy of the plan gives InProgress and no step. apply reads no condition of the stage,
// and deletes no request.
package controller
