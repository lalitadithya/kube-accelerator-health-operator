// Package pipelinepolicy reads the PipelinePolicies, and gives each stage of the pipeline the rule that decides it.
//
// Each process calls Load once at its start, so a change of a PipelinePolicy takes effect at the next start. Load
// compiles the rules of all the stages, so a bad rule stops the process. A rule name in two PipelinePolicies also
// stops it: the status of an Incident and the breakers name a rule only by its name.
//
// The rules of all the PipelinePolicies have one order: the highest priority first, then the policy name, then the
// place of the rule in its PipelinePolicy. For each stage, the first rule with the policy of the stage that matches
// the entry decides. The policy can turn the stage off with its enabled field.
//
// Each controller calls Decide with its own Stage. Before the resolution, the rules read the unresolved entries, and
// after it, all the entries.
//
// A rule that fails to evaluate does not match, but the error names it. Each stage then returns the error, and the
// reconcile runs again. The incident service has no Node, so each Node rule matches for it.
//
// Package breaker reads the circuit breaker of each rule.
package pipelinepolicy
