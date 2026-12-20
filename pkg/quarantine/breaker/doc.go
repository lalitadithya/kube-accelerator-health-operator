// Package breaker stops new quarantines when the quarantine stage quarantines too many nodes.
//
// It ports the breaker package of fault-quarantine of NVSentinel, but counts all the nodes of the cluster, not only the
// nodes with a GPU label. A breaker counts the cordons in a window of 1-second buckets that moves with the time, and
// counts each node once.
//
// The window bounds limit the cordons in the window. The cordoned bounds limit the Incidents whose quarantine holds,
// because a slow rate can quarantine all the nodes over many windows. Each kind of bound is a percentage or a number of
// nodes, and the lower one applies. A failed count is an error, never a count under the bound.
//
// The state, CLOSED or TRIPPED, is in a ConfigMap, so that a restart keeps it. The incident service reads it too. Only
// an operator resets a TRIPPED breaker: the operator sets the status of its ConfigMap to CLOSED, and restarts the
// quarantine controller.
//
// The package registers no metric, because the apiserver uses it too.
//
// Known gaps: the cordon of a deleted node counts against the node that replaces it. A port of ForgetDeletedNodes of
// NVSentinel is the fix.
package breaker
