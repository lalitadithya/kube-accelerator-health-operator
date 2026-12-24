// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained.
//
// A pass is level triggered, trusts the cache, and holds the lock of package incidentlock. It acts on an Incident that
// is not deleted or paused, with Quarantined Succeeded at the generation. For a new generation, plan makes the
// DrainPlan of stage.SelectedEntry from its rule and the cached Node, else nil. A plan error, no rule on, or no plans
// give no write.
//
// Else apply runs the new plan, never the stored plan: an eviction cannot be undone. A nil new plan gives Stopped. Else
// apply moves the selected pods, also after Succeeded. One write at the end records the result.
//
// A drain plugin moves the pods of the mode External: apply gives them in a DrainRequest of the plan, which the
// Incident controls, and waits for DrainComplete. One DrainRequest of an Incident runs at a time.
//
// A TRIPPED breaker of the policy of the plan stops apply with breaker.WaitMessage. A Drained that ended at the
// generation stays.
//
// No pass waits: a change of a pod or a DrainRequest, or a time limit, queues the pass.
package controller
