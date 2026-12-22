// Package ruleset compiles the rule sets of the policies, and finds the rule set that matches. It ports the ruleset
// package of NVSentinel.
//
// A rule set has a name, a priority, a match and an outcome. A caller wraps its own rule type, and gives Compile the
// common fields through Entry. The CRD checks the shape of the rules. Compile checks their CEL when the process starts,
// and fails as a whole on one bad rule, so the process does not start.
//
// Compile orders the rule sets by priority, and keeps the order of the configuration for equal priorities. The match
// list all gives the result of && in CEL, and any gives the result of ||. With AnyNode, a caller with no Node, such
// as the incident service, finds the rule sets that some Node can match.
//
// A rule set that fails to evaluate does not match, and the evaluation goes on. The error names each rule set that
// failed before the winner, because such a rule set could have won. A caller that must not act on a doubtful
// decision, such as the drain, then tries again.
package ruleset
