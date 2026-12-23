// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained. It ports node-drainer of NVSentinel, with its custom drain.
//
// A pass is level triggered, trusts the cache, and holds the lock of package incidentlock. It acts only on an
// Incident that is not deleted or paused, with Quarantined Succeeded at the generation. For a new generation, plan
// makes the DrainPlan of stage.SelectedEntry from its rule and the cached Node. With no open entry, the plan is nil. A
// plan error, no rule on, or no plans give no write.
//
// Else apply runs the new plan and never the stored plan, because an eviction cannot be undone. A nil new plan gives
// Stopped. Else apply moves the selected pods now, also after Succeeded. One write at the end records the result.
//
// A drain plugin moves the pods of the mode External: apply gives them in a DrainRequest of the plan, which the
// Incident controls, and waits for DrainComplete. One DrainRequest of an Incident runs at a time.
//
// No pass waits: a change of a pod or a DrainRequest, or a time limit, queues the pass.
package controller
