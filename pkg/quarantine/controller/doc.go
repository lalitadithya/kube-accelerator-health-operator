// Package controller quarantines the node of each Incident, as the quarantine sections of the PipelinePolicies say,
// with the condition Quarantined. It ports fault-quarantine of NVSentinel.
//
// A pass is level triggered, and trusts the cache. It skips a deleted Incident, which keeps its Node as it is. When
// the generation changed, plan recommends the QuarantinePlan again from the entries of
// stage.IncidentEntryToReconcile, their rules and the cached Node. An open entry gives Quarantine with the parts of
// its rule. Resolved entries give Unquarantine with the parts of all their rules. When no rule turns the quarantine
// on, the pass writes nothing.
//
// apply compares the plan with the cached Node, and patches the difference. Quarantine adds the parts that the Node
// lacks, also as a repair. The circuit breakers stop a new quarantine that changes the Node, and then count it.
// Unquarantine holds a quarantined Node while the newest Remediated is InProgress or Failed: the write keeps the
// stored plan and its generation. Else it removes the parts once. With no part to remove, a patch of the cached
// resourceVersion alone checks the cache. An error fails the pass with no write.
//
// A change of a Node queues its Incident.
package controller
