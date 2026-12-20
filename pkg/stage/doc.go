// Package stage holds the code that the controllers of the pipeline share: the pass format, the status writes, the
// stage chain, the metrics and the tracing.
//
// A pass has five steps, except in the level-triggered drainer and quarantine:
//
//  1. checkPreconditions: end the pass when it cannot start.
//  2. decide: evaluate the policy, and return a decision with its condition.
//  3. persistDecision: write a new decision with its condition, and end the pass.
//  4. execute: apply the decision as it is, with no new checks.
//  5. persistCondition: write the condition when it changed or has an older generation.
//
// Only the persist steps write. A pass takes one action at most, and no step waits.
//
// A stage reads the other stages only through their conditions and the spec of the Incident, never their sections. The
// conditions are the only state of the stages, and the sections hold their data. A stage starts when the condition of
// the stage before it has the generation of the Incident. Reports also checks its reason.
//
// Record writes the section and the condition of a stage in one server-side apply with no resourceVersion. LastWrites
// gives a pass its last write while the cache lags; the drainer and quarantine trust the cache.
package stage
