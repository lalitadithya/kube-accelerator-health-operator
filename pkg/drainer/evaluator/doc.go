// Package evaluator decides the drain of a node and the next step of a drain, as the drain sections of the
// PipelinePolicies say. It ports the evaluator of node-drainer.
//
// The drainer compiles the drain sections once, at startup. It does not start with a section that does not compile,
// or that needs a feature that it does not support yet.
//
// The rule with the highest priority that matches the failure of a plan, and has a drain section, gives its section.
// With `enabled: false` or no rule, there is no drain. A rule that fails to evaluate returns the error, because it
// could have won.
//
// The first pod policy that selects a pod gives its mode. A step moves the pods of one mode: Evict, then
// DeleteAfterTimeout with the shortest timeout first, then WaitForCompletion. Each timeout counts from the creation
// of the Incident. A forced deletion of overdue pods of Evict is a step of its own. The drain ignores a pod that no
// pod policy selects, or that has the mode Skip. No step moves a pod of the mode External: each result gives these
// pods for a drain plugin. The steps end when no other mode has pods left.
package evaluator
