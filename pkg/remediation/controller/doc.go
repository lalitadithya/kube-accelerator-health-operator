// Package controller remediates and validates the entities of a drained Incident, with the condition Remediated.
//
// A level-triggered pass holds the lock of package incidentlock. It acts on an Incident that is not deleted or
// paused, with LogCollected Succeeded at the generation or Remediated InProgress. plan takes the rule of
// stage.SelectedEntry: a target for each entity with its merged ladder and tests.
//
// apply first decides on the old steps. A higher type cancels them, and waits while one is active. A lower type, or
// no new plan, finishes them first. Then apply runs the new steps: a ladder from its active step, else each ladder
// in order. A success goes on, a failure goes to the next Remediate, a passed Validate ends a ladder.
//
// A node step in a device entry is an Escalate: the incident controller copies the open impacts to the node entry.
// After a failed test, an Escalate with no open impact fails the ladder, unless an impact has tests. Only a passed
// test gives "validated".
//
// A TRIPPED breaker of the policy of the plan gives InProgress and no step. An ended Remediated of the generation
// stays. apply reads no condition of the stage, and deletes no request.
package controller
