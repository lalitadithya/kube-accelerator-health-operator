// Package pipelinepolicy reads the PipelinePolicies, and gives each stage of the pipeline the rule that decides it.
//
// Each process calls Load once, when it starts, and gives the result to its users. Thus a change of a policy takes
// effect at the next start. Load compiles the rules of all the stages, so a bad rule stops the process.
//
// The rules of all the policies have one order: the highest priority first, then the policy name, then the place of
// the rule in its policy. For each stage, the first rule that has the section of the stage and that matches one of
// the failures decides. The section can turn the stage off with its enabled field.
//
// Each controller calls Decide with its own Stage. The quarantine, the drain, the log collection and the remediation
// read the open failures. After the resolution, the rules read all the failures.
//
// A rule that fails to evaluate does not match, but the error names it. Each stage then returns the error, and the
// pass runs again. The incident service has no Node, so each Node rule matches for it.
//
// The circuit breakers stay in each policy, and only the quarantine stage reads them.
package pipelinepolicy
