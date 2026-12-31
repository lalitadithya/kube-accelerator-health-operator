// Package breaker pauses the work of a PipelinePolicy rule when its quarantines reach a bound of its circuit breaker.
//
// One RWMutex guards the state: a map from each rule name to its breaker. The stages call only functions.
//
// The pool of a breaker is the Nodes that the match of its rule selects when each Incident rule matches. A handler of
// the Node informer counts each pool out of the lock. While the match fails on a Node, Admit returns an error.
//
// Each breaker has the ConfigMap circuit-breaker-<rule>, with CircuitBreakerLabel and the policy of the rule as owner.
// It keeps only the state of the breaker. Load runs at the start of the leader: it creates an absent ConfigMap, and
// refuses one with no label or owner. A quarantine that holds fills a slot of the breaker of its rule, and each window
// starts empty. Until the load ends, the functions fail.
//
// Admit counts a new quarantine in the breaker of its rule. At a bound, it trips the breaker, writes TRIPPED and
// refuses. A trip stops each reconcile of the rule, through Stops, until a reset. The other rules go on.
package breaker
