// Package controller remediates and validates the entities of a drained Incident, as the remediation and revalidation
// sections of the PipelinePolicies say, with the condition Remediated. It ports fault-remediation of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It holds the lock of package incidentlock. It acts when the
// Incident is not deleted or paused, and LogCollected is Succeeded at the generation or Remediated is InProgress. plan
// takes the rule of stage.SelectedEntry: a target for each entity with its merged ladder and tests. A node entry
// targets the node.
//
// apply first decides on the old steps. A higher type cancels them, and waits while one is active. A lower type, or
// no new plan, finishes them first. Then apply runs the new steps: a ladder with an active step from it, else each
// ladder in order. A success goes on, a failure goes to the next Remediate, and a passed Validate ends a ladder.
//
// A rung on the node in a device entry is an Escalate: the end write adds its requests, and the incident controller
// copies the impacts to the node entry.
//
// apply reads no condition of the stage, and deletes no request: a deleted request comes back.
package controller
