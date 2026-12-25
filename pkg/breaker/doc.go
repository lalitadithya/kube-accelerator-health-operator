// Package breaker stops the new quarantines of a PipelinePolicy when too many nodes fail at once.
//
// One RWMutex guards the state, and the stages call only functions.
//
// Each rule with an enabled circuit breaker has a breaker. Its pool is the Nodes that the match of the rule selects
// when each Incident rule matches. A handler of the Node informer counts each pool out of the lock. While the match
// fails on a Node, Admit returns an error.
//
// Each policy with breakers has a ConfigMap with its name, ConfigMapLabel and the policy as owner. The ConfigMap keeps
// only the state of the breaker of each rule. Load runs at the start of the leader: it creates an absent ConfigMap,
// refuses one with no label or owner, and waits for the first list of the handler. A quarantine that holds fills a
// slot of the breaker of its rule, and each window starts empty. Until the load ends, the functions fail.
//
// Admit counts a new quarantine in the breaker of its rule. At a bound, it trips the breaker, writes TRIPPED and
// refuses. A failed write refuses too. A trip pauses each stage of the policy, through Tripped, until a reset.
package breaker
