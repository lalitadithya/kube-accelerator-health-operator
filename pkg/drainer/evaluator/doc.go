// Package evaluator decides the drain of a node and the next step of a drain, as the drain sections of the
// PipelinePolicies say. It ports the evaluator of node-drainer.
//
// The drainer compiles the drain sections once, at startup: a policy change takes effect at the next start. The
// drainer does not start with a section that does not compile, or that needs a feature that it does not support yet.
//
// The rule with the highest priority that matches one of the failures, and that has a drain section, decides. A
// section with `enabled: false`, or no rule, gives no drain. A rule that fails to evaluate could have won, so the
// evaluation then returns the error and decides nothing. A drain that runs keeps its recorded rule: when the rule is
// gone, the evaluation fails with ErrRuleGone.
//
// The first pod policy that selects a pod gives its mode. A step moves the pods of one mode: Evict, then
// DeleteAfterTimeout with the shortest timeout first, then WaitForCompletion. Each timeout counts from the start of
// the drain. The drain ignores a pod that no pod policy selects, or that has the mode Skip. The drain ends when no
// mode has pods left.
package evaluator
