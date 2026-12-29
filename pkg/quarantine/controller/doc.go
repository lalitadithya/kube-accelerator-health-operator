// Package controller quarantines the node of each Incident as the PipelinePolicies say, with the condition
// Quarantined.
//
// A pass is level triggered, trusts the cache and holds the lock of pkg/incident/lock. It skips a deleted or a
// paused Incident. For a new generation, plan recommends Quarantine with the type of stage.SelectedEntry and
// the parts of its rule. With no open entry, it recommends Unquarantine with the parts of the rules of each entry.
// With no rule on, the pass writes nothing and keeps the quarantine.
//
// A lower type holds a quarantined Node, and repairs it, while Remediated is InProgress or Failed. Else apply patches
// the Node from one diff: it adds the parts that the Node lacks, also as a repair, and lifts the parts of the old plan.
// Unquarantine lifts on each pass: a Node event of a part that the cache did not have yet lifts it in a later pass.
//
// A first quarantine, also with no patch, calls breaker.Admit with the rule of the plan, which the status keeps. The
// release calls breaker.Release after the patch. While the policy of a held quarantine is TRIPPED, the pass changes no
// Node and writes nothing. The workers wait for the breaker load.
//
// A plan or apply error goes into the message of Quarantined with the stored plan, and the pass retries. A quarantine
// that holds stays True and Succeeded at the generation of its plan: the breaker load counts it, and the drainer waits.
package controller
