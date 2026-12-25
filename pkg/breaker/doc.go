// Package breaker stops the new quarantines of a PipelinePolicy when too many nodes fail at once.
//
// One RWMutex guards the state, and the stages call only functions.
//
// Each breaker guards a pool: the Nodes that its match selects, or all the Nodes. A handler of the Node informer counts
// each pool out of the lock. The match of the old and of the new Node decide an update. While the match fails on a
// Node, Admit returns an error.
//
// Each policy with breakers has a ConfigMap with its name, ConfigMapLabel and the policy as owner, which keeps only the
// states. Load runs at the start of the leader: it creates an absent ConfigMap, refuses one with no label or owner, and
// waits for the first list of the handler. The quarantines that hold fill the slots, and each window starts empty.
// Until the load ends, the functions fail.
//
// Admit counts the node once in each breaker that guards it. At a bound, it trips the breaker, writes TRIPPED and
// refuses. A failed write refuses too. With Tripped, the stages pause the work of the policy.
//
// To reset a TRIPPED breaker, set its state to CLOSED, and restart the controller-manager.
package breaker
