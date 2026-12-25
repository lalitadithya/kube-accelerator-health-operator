// Package ruleset compiles the rule sets of the policies, and finds the rule set that matches.
//
// A rule set has a name, a priority, a match and an outcome. Each caller gives Compile its rule type through Item. The
// CRD checks the shape of the rules, and Compile checks their CEL: one bad rule stops the start of the process.
//
// Compile orders the rule sets by priority, and keeps the order of the configuration for equal priorities. The match
// list all gives the result of && in CEL, and any gives the result of ||. AnyNode, for a caller with no Node such as
// the incident service, matches each Node rule. AnyEntry, for a caller with no entry such as a circuit breaker,
// matches each Incident rule.
//
// A Pod rule reads only the pods of the namespaces of its glob, where `*` is any text and `?` is one character.
//
// A rule set that fails to evaluate does not match, and the evaluation goes on. The error names each rule set that
// failed before the winner, because it could have won. A caller that must not act on a doubtful decision, such as the
// drain, then tries again.
package ruleset
