// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained. It ports node-drainer of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts only when the Incident is not deleted, and Quarantined is
// Succeeded at the generation. When the generation changed, plan makes the DrainPlan again from the open entry of
// stage.IncidentEntryToReconcile, its rule and the cached Node. With no open entry, the plan is nil. The plan copies
// the pod policies, so a drain goes on when its rule is gone. A plan error, such as a Node that the cache lacks,
// fails the pass with no write. When no rule turns the drain on, the pass writes nothing.
//
// No plans give no write, and a nil new plan gives Stopped. Else apply gets both plans. It moves the selected pods on
// the node now, also after Succeeded. Each timeout counts from the creation of the Incident. One write at the end
// records the plan, the condition and the generation.
//
// No pass waits: a change of a pod queues the Incident, and a time limit gives a requeue.
package controller
