// Package controller remediates and validates the entities of a drained Incident, as the remediation and revalidation
// sections of the PipelinePolicies say, with the condition Remediated. It ports fault-remediation of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts when the Incident is not deleted, its response is not
// paused, and Drained is Succeeded at the generation or Remediated is InProgress. Only the drain allows new work. Then
// plan takes the rule of stage.SelectedEntry: one target for each entity, with the merged ladder of its impacts, the
// parameters and the tests. The priority list orders the actions of a merged ladder.
//
// apply runs the first step of each target. Step 1 creates or follows the RemediationRequest <hash>-<action>. Step 2
// waits for the failure to resolve, at most the cool-down. Step 3 creates or follows the ValidationRequest. Step 4
// gives Remediated. The node comes first.
//
// apply compares the types of the two plans. A lower type runs the stored plan to Succeeded first, and Failed holds
// it. Each move deletes the requests of the stored plan. A restart waits for all of them to go, and another type for a
// name that the new plan uses.
package controller
