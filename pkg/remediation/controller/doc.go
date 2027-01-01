// Package controller remediates and validates the entities of a drained Incident, with the condition Remediated.
//
// A reconcile holds the lock of pkg/incident/lock. It skips a deleted or paused Incident, and needs LogCollected
// Succeeded at the generation or Remediated Started or InProgress. plan gives each entity of stage.SelectedEntry a
// target with its merged ladder, revision and revalidation tests.
//
// apply finishes the old steps first for a lower type, or with no new plan and no unresolved higher entry. Else it
// cancels the old steps that the new steps lack, and waits while one cannot stop. Then it stores a new plan as Started:
// the next reconcile starts its steps. A ladder with a running step goes first.
//
// A node step in a device entry escalates its unresolved impacts to the node entry. After a failed test, or a failed
// step with no escalation, an Escalate with no unresolved impact fails the ladder unless an impact has tests.
//
// A TRIPPED breaker of the plan rule stops the reconcile with no write. apply reads no stage condition and deletes no
// request. Only a new plan, its first step, request, error or end writes. Remediated has the generation of its plan.
package controller
