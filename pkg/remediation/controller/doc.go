// Package controller remediates and validates the entities of a drained Incident, as the remediation and revalidation
// sections of the PipelinePolicies say, with the condition Remediated. It ports fault-remediation of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts when the Incident is not deleted, and Drained is Succeeded
// at the generation or Remediated is InProgress. Only the drain allows new work. Then plan takes the rule of the open
// entry of stage.IncidentEntryToReconcile: its impacted entities, the parameters of its remediation section and the
// tests of its revalidation section.
//
// apply runs plans only. Each entity names its failure and the place of its impact, and so its requests. Step 1
// creates or follows the RemediationRequest. Step 2 waits for the failure to resolve, at most the cool-down. Step 3
// creates or follows the ValidationRequest. Step 4 gives Remediated. The node comes first.
//
// apply runs the stored plan while its work runs, and the write keeps the stored plan and its generation. Then it runs
// the new plan, which the write saves. A failure that opens again finds its ended request, and gives Failed.
package controller
