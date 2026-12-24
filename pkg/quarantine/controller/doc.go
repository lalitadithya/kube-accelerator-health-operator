// Package controller quarantines the node of each Incident, as the quarantine sections of the PipelinePolicies say,
// with the condition Quarantined.
//
// A pass is level triggered, trusts the cache and holds the lock of package incidentlock. It skips a deleted or a
// paused Incident. For a new generation, plan recommends Quarantine with the type of stage.SelectedEntry and
// the parts of its rule. With no open entry, it recommends Unquarantine with the parts of the rules of all the
// entries. With no rule on, the pass writes nothing.
//
// A lower type holds a quarantined Node while Remediated is InProgress or Failed. Else apply patches the Node from one
// diff: it adds the parts that the Node lacks, also as a repair, and lifts the parts of the old plan. Unquarantine
// lifts on each pass. With no part to lift, a patch of the cached resourceVersion alone checks the cache.
//
// A first quarantine, also with no patch, calls breaker.Admit before the patch, and the status keeps the policy of
// the plan. The release calls breaker.Release after the patch. While the policy of a quarantine that holds is
// TRIPPED, the pass changes no Node and writes nothing. The workers wait for the breaker load.
package controller
