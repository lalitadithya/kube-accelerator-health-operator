// Package breaker stops new quarantines when the quarantine stage quarantines too many nodes.
//
// A breaker counts all the nodes of the cluster. It counts the cordons in a window of 1-second buckets that moves with
// the time, and counts each node once.
//
// The bound maxQuarantinedInWindow limits the cordons in the window. The bound maxQuarantined limits the Incidents
// whose quarantine holds, because a slow rate can quarantine all the nodes over many windows. Each bound is a number of
// nodes or a percentage of the nodes, rounded up. A failed count is an error, never a count under the bound.
//
// The state, CLOSED or TRIPPED, is in a ConfigMap, so that a restart keeps it. A start fails when it cannot read the
// state, or when the ConfigMap has another state. Only an operator resets a TRIPPED breaker: the operator sets the
// status of its ConfigMap to CLOSED, and restarts the quarantine controller.
//
// The cordon of a deleted node stays in the window, also for the node that replaces it.
package breaker
