// Package evaluator decides the remediation of a node with the remediation sections of the PipelinePolicies.
//
// The sections take the place of the stop rule sets of fault-remediation. A candidate is an open failure whose
// recovery ladder starts with an action, on the node or on a device of the node. The stage runs only the first step of
// a ladder. A step at the scope of a device acts on the device, and any other step acts on the node. NONE is an action
// as any other, and the actions have no configuration: a failure that needs no remediation comes as INFO.
//
// One rule decides for all the candidates: the rule with the highest priority that matches a failure and has a
// remediation section. A rule with no remediation section is a disabled rule set for this stage. The first candidate
// whose failure the rule matches gives the action, and the NodeFailed failures come first. A section with
// `enabled: false`, or no match, stops the remediation. A rule that fails to evaluate could have won, so the decision
// is an error. The rules read the live Node, so a cache that lags cannot choose the remediation.
package evaluator
