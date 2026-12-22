// Package controller quarantines the node of each Incident, as the quarantine sections of the PipelinePolicies say,
// with the condition Quarantined. It ports fault-quarantine of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It holds the lock of package incidentlock. It skips a deleted
// Incident and a paused response. When the generation changed, plan recommends Quarantine with the type of
// stage.SelectedEntry and the parts of its rule. With no open entry, it recommends Unquarantine with the parts of the
// rules of all the entries. With no rule on, the pass writes nothing.
//
// apply compares the types of the stored plan and the new plan. A lower type holds a quarantined Node while Remediated
// is InProgress or Failed, and the write keeps the stored plan.
//
// Else apply patches the Node from one diff. It adds the parts of Quarantine that the Node lacks, also as a repair, and
// lifts the parts of the old plan only. Unquarantine lifts its parts and those of the old plan on each pass. With no
// part to lift, a patch of the cached resourceVersion alone checks the cache. The circuit breakers can stop a new
// quarantine.
//
// A change of a Node queues its Incidents.
package controller
