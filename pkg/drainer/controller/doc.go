// Package controller moves the workloads off the quarantined node of each Incident, as the drain sections of the
// PipelinePolicies say, with the condition Drained. It ports node-drainer of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It holds the lock of package incidentlock. It acts only when the
// Incident is not deleted, its response is not paused, and Quarantined is Succeeded at the generation. When the
// generation changed, plan makes the DrainPlan again from stage.SelectedEntry, its rule and the cached Node: its type,
// the devices of a device entry, and the pod policies. With no open entry, the plan is nil. A plan error fails the
// pass with no write. With no rule on, the pass writes nothing.
//
// No plans give no write. Else apply runs the new plan and never the stored plan, because an eviction cannot be
// undone. A nil new plan gives Stopped. Else apply moves the selected pods on the node now, also after Succeeded. Each
// timeout counts from the creation of the Incident. One write at the end records the result.
//
// No pass waits: a change of a pod queues the Incidents of its node, and a time limit gives a requeue.
package controller
