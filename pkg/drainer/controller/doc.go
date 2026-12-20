// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained. It ports node-drainer of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It acts only when the Incident is not deleted, and Quarantined is
// Succeeded or Paused at the generation. When the generation changed, plan makes the DrainPlan again from the entry of
// stage.IncidentEntryToReconcile, its rule and the cached Node. The plan copies the pod policies, so a drain goes on
// when its rule is gone. A plan error, such as a Node that is not in the cache, fails the pass with no write, and the
// pass runs again. When no rule turns the drain on, the pass writes nothing.
//
// No plans give no write, and a nil new plan gives Stopped. Else apply gets the old and the new plan. It moves the
// selected pods on the node now, also after Succeeded. Each timeout counts from the creation of the
// Incident. One write at the end records the plan, the condition and the generation.
//
// No pass waits: a change of a pod queues the Incident, and a time limit gives a requeue.
package controller
