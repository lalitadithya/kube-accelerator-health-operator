// Package controller remediates and validates the entities of a drained Incident, as the remediation and revalidation
// sections of the PipelinePolicies say, with the condition Remediated. It ports fault-remediation of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts when the Incident is not deleted or paused, and Drained is
// Succeeded at the generation or Remediated is InProgress. plan takes the rule of stage.SelectedEntry: a target for
// each entity, in the order of the impacts, with their merged ladder and tests.
//
// apply first decides on the old steps. A higher type cancels them, and waits while one is active. A lower type, or
// no new plan, finishes them first. Then apply runs the new steps. calculateSteps gives each entity a ladder of the
// steps of package steps. A ladder with an active step runs from that step, else runSteps walks each ladder in order
// from its first step: a success goes on, a failure goes to the next Remediate, and a passed Validate ends the ladder.
//
// apply reads no condition of the stage: each result comes from the walk. The stage deletes no request, and a
// deleted request comes back.
package controller
