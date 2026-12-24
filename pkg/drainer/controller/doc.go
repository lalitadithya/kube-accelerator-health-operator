// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained.
//
// A pass is level triggered, trusts the cache, and holds the lock of package incidentlock. It acts on an Incident that
// is not deleted or paused, with Quarantined Succeeded at the generation. For a new generation, plan makes the
// DrainPlan of stage.SelectedEntry from its rule and the cached Node. No rule on, or no plans, give no write. A plan
// error gives Drained Failed, and keeps the stored plan for the next pass.
//
// apply runs the new plan, never the stored plan: an eviction cannot be undone. A nil new plan gives Stopped. Else
// apply moves the selected pods, also after Succeeded. Its errors show in Drained. One write records the result.
//
// The pods of the mode External go to a drain plugin in a DrainRequest, which the Incident controls. One DrainRequest
// of an Incident runs at a time, until DrainComplete.
//
// A TRIPPED breaker of the policy of the plan stops apply. No pass waits: a change of a pod or a DrainRequest, or a
// time limit, queues the pass.
package controller
