// Package controller quarantines the node of each Incident as the PipelinePolicies say, with the condition
// Quarantined.
//
// A level-triggered reconcile trusts the cache and holds the lock of pkg/incident/lock. It skips a deleted or paused
// Incident, and plans again at a new generation or with no plan stored. plan recommends Quarantine with the type of
// stage.SelectedEntry and the parts of its rule. With no unresolved entry, plan evaluates no rule: Unquarantine takes
// the parts of the stored plan. With no rule on, or with no unresolved entry and no Quarantined, the reconcile writes
// nothing.
//
// A lower type holds a quarantined Node, and repairs it, while Remediated is Started, InProgress or Failed. Else apply
// patches the Node from one diff: it adds the parts that the Node lacks, also as a repair, and lifts old parts.
// Unquarantine lifts them on each reconcile.
//
// A first quarantine calls breaker.Admit with its rule. A refusal, or a TRIPPED rule of a held quarantine, stops the
// reconcile with no write. Unquarantine calls breaker.Unquarantine. The workers wait for the breaker load.
//
// Quarantined has the generation of the stored plan, also after an error in its message. A quarantine that holds stays
// True there, and the drainer waits.
package controller
