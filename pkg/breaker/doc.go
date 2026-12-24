// Package breaker stops the new quarantines of a PipelinePolicy when too many nodes fail at once.
//
// One RWMutex guards the breakers of each policy, and the stages call only functions.
//
// Each policy with breakers has one ConfigMap with the name of the policy, ConfigMapLabel and the policy as owner. It
// keeps only the states. Load runs when the replica becomes the leader. It creates an absent ConfigMap, keeps a stored
// state, and refuses a ConfigMap with no label or owner. The quarantines that hold in the Incidents give the
// quarantined slots, and each window starts empty. Until the load ends, the functions fail and the workers wait.
//
// Admit counts the node once. At a bound, it trips the breaker, writes TRIPPED and refuses. A failed write refuses
// too, and the next admission writes it again. Else Admit adds the node to the slots. Release and Forget change only
// memory. With Tripped, the stages pause the work of the policy.
//
// After a crash between a Node patch and the status write, the load misses the node. Its next pass is a first
// quarantine again.
//
// To reset a TRIPPED breaker, set its state to CLOSED, and restart the controller-manager.
package breaker
