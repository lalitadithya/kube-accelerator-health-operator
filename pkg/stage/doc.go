// Package stage holds the code that the controllers of the pipeline share: the format of a pass, the status writes,
// the chain of the stages, the metrics and the tracing.
//
// A pass has five steps:
//
//  1. checkPreconditions: end the pass when it cannot start.
//  2. decide: evaluate the policy, and return a decision with its condition.
//  3. persistDecision: write a new decision with its condition, and end the pass.
//  4. execute: apply the decision as it is, with no new checks.
//  5. persistCondition: write the condition when it changed or has an older generation.
//
// Only the persist steps write the object of the pass. A pass takes one action at most, and no step waits.
//
// A stage reads the other stages only through their conditions and the spec of the Incident, never their sections. The
// conditions are the only state of the stages, and the sections hold the data of the decisions. A stage starts when the
// condition of the stage before it has the generation of the Incident.
//
// Record writes the section and the condition of a stage in one server-side apply with no resourceVersion. LastWrites
// gives a pass the last write of its stage while the cache lags.
package stage
