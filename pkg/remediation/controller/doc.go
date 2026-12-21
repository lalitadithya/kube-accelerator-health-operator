// Package controller remediates and validates the entities of a drained Incident, as the remediation and revalidation
// sections of the PipelinePolicies say, with the condition Remediated. It ports fault-remediation of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts when the Incident is not deleted, its response is not
// paused, and Drained is Succeeded at the generation or Remediated is InProgress. Then plan takes the rule of
// stage.SelectedEntry: one target for each entity with the merged ladder and tests of its impacts, and the parameters
// and tests of the rule. The priority list orders the merged actions.
//
// apply runs the first step of each target. Step 1 creates or follows the RemediationRequest <hash>-<action>. Step 2
// waits for the failure to resolve, at most the cool-down, but not for autoResolveOnValidation impacts. Step 3 creates
// or follows the ValidationRequest with all the tests, and step 4 gives Remediated.
//
// apply compares the types of the two plans. A lower type runs the stored plan to Succeeded first, and Failed holds
// it. Each move deletes the requests of the stored plan. A restart waits for all of them to go, and another type for a
// name that the new plan uses.
package controller
