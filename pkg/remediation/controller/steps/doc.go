// Package steps holds the steps of the remediation ladders. Each recovery step of the merged ladder of an entity gives
// a Remediate, a CoolOff and a Validate. A node step in a device entry gives an Escalate. A node-group
// step, or an entity that cannot run, gives a Fail.
//
// Execute runs a step for one reconcile, and gives the message of Remediated. IsActive tells whether its request runs.
// Cancel tells whether it can stop now: a started Remediate or Validate cannot.
//
// Remediate creates the RemediationRequest of its action, and waits for its end, with no timeout.
//
// CoolOff reads the condition CoolOff of the request of its recovery step. With none, it judges whether the impacts
// resolved in the cool-down, and records it. Impacts with validation tests do not count.
//
// Validate creates the ValidationRequest of its recovery step. With no test it passes, and with more than MaxTests it
// fails. A pass counts while the impacts stay resolved.
//
// Escalate requests the escalation of each open impact of its entity, also one with tests, with its count, and succeeds
// when none is open. After a failed test or step, the controller can fail the ladder there. Escalated needs the current
// count.
package steps
