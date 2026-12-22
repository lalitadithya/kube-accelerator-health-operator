// Package evaluator decides the drain of a node and the next step of a drain, as the drain sections of the
// PipelinePolicies say. It ports the evaluator of node-drainer.
//
// The drainer compiles the drain sections once, at startup: a policy change takes effect at the next start. The
// drainer does not start with a section that does not compile, or that needs a feature that it does not support yet.
//
// The rule with the highest priority that matches the failure of a plan, and has a drain section, gives the section
// of the plan. With `enabled: false` or no rule, there is no drain. A rule that fails to evaluate could have won, so
// the evaluation then returns the error.
//
// The first pod policy that selects a pod gives its mode. A step moves the pods of one mode: Evict, then
// DeleteAfterTimeout with the shortest timeout first, then WaitForCompletion. Each timeout counts from the creation
// of the Incident. A forced deletion of overdue pods of Evict is the one action of its step, which then waits. The
// drain ignores a pod that no pod policy selects, or that has the mode Skip. The drain ends when no mode has pods left.
package evaluator
